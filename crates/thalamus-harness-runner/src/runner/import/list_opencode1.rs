//! The chats that are read from OpenCode 1's tables. OpenCode 2 keeps its store in the same
//! file, in tables of its own. It adds them when it opens the file for the first time, and
//! converts every chat into them then, once. It never looks at OpenCode 1's tables again. So
//! when a person goes on in OpenCode 1 afterwards, the file has chats that OpenCode 2 doesn't
//! know, and chats of which OpenCode 2 has an older state.
use super::{clean_title, decode_session_row, opencode2, Session};
use crate::{runner::import::marked_message, sqlite_integer::read_u64};
use rusqlite::{Connection, OptionalExtension};
use serde::Serialize;
use std::collections::HashMap;

/// Whether only OpenCode 1 has opened the store `conn`.
pub(in crate::runner::import) fn is_store(conn: &Connection) -> rusqlite::Result<bool> {
    Ok(has(conn, "table", "session")? && !has(conn, "table", "session_v2")?)
}

/// Whether the store has the chats of both programs.
pub(super) fn is_shared(conn: &Connection) -> rusqlite::Result<bool> {
    Ok(has(conn, "table", "session")?
        && has(conn, "table", "session_v2")?
        && marked_message::has_old_tables(conn)?)
}

/// Whose tables a chat is read from.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub(in crate::runner::import) enum Origin {
    #[default]
    OpenCode2,
    /// OpenCode 2 has never converted the chat.
    OpenCode1,
    /// OpenCode 2 has converted the chat, and it went on in OpenCode 1 afterwards.
    #[serde(rename = "opencode1")]
    OpenCode1Later,
}

impl Origin {
    /// Whether the chat's row in the list says nothing about where it is read from: OpenCode 1
    /// is named only for a chat that OpenCode 2 has too.
    pub(super) fn is_unsaid(&self) -> bool {
        *self != Self::OpenCode1Later
    }
}

/// Whose tables the main chat `native` is read from. This goes by the chat, not by the store:
/// one store can have chats of every kind.
pub(in crate::runner::import) fn origin(
    conn: &Connection,
    native: &str,
) -> rusqlite::Result<Origin> {
    if is_store(conn)? {
        return Ok(Origin::OpenCode1);
    }
    if !is_shared(conn)? {
        return Ok(Origin::OpenCode2);
    }
    let updated: Option<(i64, Option<i64>)> = conn
        .prepare_cached(
            "SELECT old.time_updated, new.time_updated
             FROM session AS old LEFT JOIN session_v2 AS new ON new.id=old.id
             WHERE old.id=?1 AND old.parent_id IS NULL",
        )?
        .query_row([native], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    Ok(match updated {
        None => Origin::OpenCode2,
        Some((_, None)) => Origin::OpenCode1,
        Some((old, Some(new))) if went_on(conn, native, old, new)? => Origin::OpenCode1Later,
        Some(_) => Origin::OpenCode2,
    })
}

/// The time of OpenCode 2's newest message. It keeps the id and the time of each message that
/// it converts, and gives what it adds while converting the time of the message that it
/// belongs to.
const NEWEST_IN_2: &str = "SELECT MAX(time_created) FROM session_message WHERE session_id=?1";
const NEWEST_IN_1: &str = "SELECT time_created, id FROM message WHERE session_id=?1
     ORDER BY time_created DESC, id DESC LIMIT 1";

/// Whether OpenCode 1 has the newer state of a chat that OpenCode 2 has converted. `old` and
/// `new` say when the chat last changed in OpenCode 1 and in OpenCode 2. Only the end of the
/// chat is looked at, through the indexes, so a long chat takes no longer than a short one.
fn went_on(conn: &Connection, native: &str, old: i64, new: i64) -> rusqlite::Result<bool> {
    let in_2: Option<i64> = conn
        .prepare_cached(NEWEST_IN_2)?
        .query_row([native], |row| row.get(0))?;
    let in_1: Option<(i64, String)> = conn
        .prepare_cached(NEWEST_IN_1)?
        .query_row([native], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    let (at, id) = match in_1 {
        Some((at, id)) if Some(at) > in_2 => (at, id),
        // Neither has a message that the other lacks at its end. A new title, or a reply that
        // ended only after the conversion, changes nothing but the chat's time. OpenCode 1
        // has that change, and all the rest too.
        in_1 if in_1.as_ref().map(|(at, _)| *at) == in_2 => return Ok(old > new),
        _ => return Ok(false),
    };
    let converted: bool = conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM session_message WHERE id=?1)")?
        .query_row([id], |row| row.get(0))?;
    if converted {
        return Ok(false);
    }
    // OpenCode 2 can lack a message that was there at the conversion. It leaves some out, such
    // as a compaction that failed; then the chat converts to the same again, so reading it
    // from OpenCode 1 loses nothing. Or the person undid the end of the chat in OpenCode 2,
    // which changes the chat's time there. OpenCode 1 would bring that end back, so then the
    // message has to be newer than the conversion.
    Ok(old >= new || conversion_start(conn)?.is_none_or(|start| at > start))
}

/// When OpenCode 2 began to convert the store. `None` if it kept no record of it.
fn conversion_start(conn: &Connection) -> rusqlite::Result<Option<i64>> {
    if !has(conn, "table", "kv")? {
        return Ok(None);
    }
    conn.prepare_cached("SELECT time_created FROM kv WHERE key='migration.v1-v2'")?
        .query_row([], |row| row.get(0))
        .optional()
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

/// One chat, as [`page_query`] reads it.
fn one_query(message_index: &str) -> String {
    format!(
        "SELECT id, title, directory, time_created, time_updated, version,
            (SELECT COUNT(*) FROM message INDEXED BY {message_index} WHERE session_id = page.id)
         FROM session AS page WHERE id=?1"
    )
}

/// Up to `limit` and one more main chats after the cursor, newest first, of a store that only
/// OpenCode 1 has opened.
pub(super) fn sessions(
    conn: &Connection,
    time: Option<i64>,
    id: Option<&str>,
    limit: u16,
) -> rusqlite::Result<Vec<Session>> {
    let index = message_index(conn)?;
    let mut rows = conn
        .prepare(&page_query(&index))?
        .query_map((time, id, i64::from(limit) + 1), decode_session_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let api = has(conn, "index", "session_message_session_type_seq_idx")?;
    // The extra row only signals another page.
    for row in rows.iter_mut().take(usize::from(limit)) {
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
                .query_row([&row.session], |count| read_u64(count, 0))?;
            if row.title.is_empty() {
                row.title = opencode2::first_user_text(conn, &row.session, None, None)?
                    .as_deref()
                    .and_then(clean_title)
                    .unwrap_or_default();
            }
        }
        complete(conn, &index, row)?;
    }
    Ok(rows)
}

/// Say whether the chat can be imported, and name it after its first prompt if it has no title.
fn complete(conn: &Connection, index: &str, row: &mut Session) -> rusqlite::Result<()> {
    if !row
        .writer_version
        .as_deref()
        .is_some_and(opencode2::stable_open_code_1)
    {
        row.refuse(opencode2::unproven_version());
    }
    if row.title.is_empty() {
        row.title = first_prompt(conn, index, &row.session)?
            .as_deref()
            .and_then(clean_title)
            .unwrap_or_default();
    }
    Ok(())
}

/// The main chats of each program, and when each last changed there. Both tables are read
/// through and put together in memory: a lookup in one for each chat of the other takes twice
/// as long.
const TIMES_IN_1: &str = "SELECT id, time_updated FROM session WHERE parent_id IS NULL";
const TIMES_IN_2: &str = "SELECT id, time_updated FROM session_v2 WHERE parent_id IS NULL";

/// `?4` has the ids of the chats that are read from OpenCode 1's tables.
const SHARED_PAGE: &str = "
    SELECT id, title, directory, time_created, time_updated, version, 0 FROM (
        SELECT id, title, directory, time_created, time_updated, version FROM session_v2
        WHERE parent_id IS NULL AND id NOT IN (SELECT value FROM json_each(?4))
        UNION ALL
        SELECT id, title, directory, time_created, time_updated, version FROM session
        WHERE id IN (SELECT value FROM json_each(?4))
    )
    WHERE ?1 IS NULL OR time_updated < ?1 OR (time_updated = ?1 AND id > ?2)
    ORDER BY time_updated DESC, id LIMIT ?3";

/// [`sessions`] of a store that has the chats of both programs, each chat once. The rows that
/// come from OpenCode 1's tables are complete and name their [`Origin`]. The others are left
/// to the caller, without the number of their messages.
pub(super) fn shared_sessions(
    conn: &Connection,
    time: Option<i64>,
    id: Option<&str>,
    limit: u16,
) -> rusqlite::Result<Vec<Session>> {
    let index = message_index(conn)?;
    let times = |query| {
        conn.prepare(query)?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<HashMap<String, i64>>>()
    };
    let (in_1, in_2) = (times(TIMES_IN_1)?, times(TIMES_IN_2)?);
    let before = |at: &i64| time.is_none_or(|time| *at < time);
    // The chats whose place in the list doesn't depend on where they are read from. They alone
    // fill the page down to `last`, so nothing older is on it, and only a chat with another
    // time in each program that can be on it has to be looked at here.
    let fixed = in_1
        .iter()
        .filter(|(id, old)| in_2.get(*id).is_none_or(|new| new == *old))
        .chain(in_2.iter().filter(|(id, _)| !in_1.contains_key(*id)));
    let mut fixed: Vec<i64> = fixed.map(|(_, at)| *at).filter(before).collect();
    fixed.sort_unstable_by(|a, b| b.cmp(a));
    let last = fixed.get(usize::from(limit)).copied();
    let on_page =
        |at: i64| time.is_none_or(|time| at <= time) && last.is_none_or(|last| at >= last);
    let mut read_here = HashMap::new();
    let mut same_time = HashMap::new();
    for (native, old) in in_1 {
        match in_2.get(&native).copied() {
            None => {
                read_here.insert(native, Origin::OpenCode1);
            }
            Some(new) if new == old => {
                same_time.insert(native, old);
            }
            Some(new) => {
                if (on_page(old) || on_page(new)) && went_on(conn, &native, old, new)? {
                    read_here.insert(native, Origin::OpenCode1Later);
                }
            }
        }
    }
    let ids = serde_json::json!(read_here.keys().collect::<Vec<_>>()).to_string();
    let mut rows = conn
        .prepare(SHARED_PAGE)?
        .query_map((time, id, i64::from(limit) + 1, ids), decode_session_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for row in rows.iter_mut().take(usize::from(limit)) {
        // Most chats have the same time in both, and only the ones on the page are looked at.
        row.origin = match (read_here.get(&row.session), same_time.get(&row.session)) {
            (Some(origin), _) => *origin,
            (None, Some(&at)) if went_on(conn, &row.session, at, at)? => Origin::OpenCode1Later,
            _ => continue,
        };
        *row = Session {
            origin: row.origin,
            ..conn
                .prepare_cached(&one_query(&index))?
                .query_row([&row.session], decode_session_row)?
        };
        complete(conn, &index, row)?;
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
