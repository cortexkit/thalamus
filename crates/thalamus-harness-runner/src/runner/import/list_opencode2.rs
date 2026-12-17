use super::{
    clean_title, nonnegative_integer, source_root, text_content, Code, Cursor, Page, Session,
    State, Subagent, Unsupported,
};
use crate::{host_db, runner::host::ServerRole};
use rusqlite::OptionalExtension;
use serde_json::Value;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

pub(in crate::runner::import) fn location() -> Option<PathBuf> {
    Some(source_root("XDG_DATA_HOME", Path::new(".local/share"))?.join("opencode/opencode.db"))
}

pub fn list(location: &Path, own_root: Option<&Path>, after: Cursor<'_>, limit: u16) -> Page {
    let path = match location.canonicalize() {
        Ok(path) => path,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Page::empty(location, State::None)
        }
        Err(_) => return Page::empty(location, State::Unreadable),
    };
    if own_root.is_some_and(|root| is_own_database(&path, root)) {
        return Page::empty(location, State::None);
    }
    match host_db::open_readonly(&path).and_then(|db| db.read(|conn| sessions(conn, after, limit)))
    {
        Ok(mut rows) => {
            let limit = usize::from(limit);
            let has_more = rows.len() > limit;
            rows.truncate(limit);
            Page::new(location, 0, rows, has_more)
        }
        Err(_) => Page::empty(location, State::Unreadable),
    }
}

pub(in crate::runner::import) fn is_own_database(path: &Path, root: &Path) -> bool {
    [ServerRole::Heads, ServerRole::Workers]
        .into_iter()
        .any(|role| {
            let own = root
                .join(role.handle_id())
                .join("data/opencode/opencode.db");
            own.canonicalize().is_ok_and(|own| own == path) || same_inode(path, &own)
        })
}

#[cfg(unix)]
fn same_inode(path: &Path, own: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    match (path.metadata(), own.metadata()) {
        (Ok(a), Ok(b)) => (a.dev(), a.ino()) == (b.dev(), b.ino()),
        _ => false,
    }
}

#[cfg(not(unix))]
fn same_inode(_: &Path, _: &Path) -> bool {
    false
}

// Select the page before counting messages, and use only the covering index for the counts.
pub const PAGE_QUERY: &str = "
    SELECT id, title, directory, time_created, time_updated, version,
        (SELECT COUNT(*) FROM session_message INDEXED BY session_message_session_type_seq_idx
         WHERE session_id = page.id AND type IN ('user', 'assistant'))
    FROM (
        SELECT id, title, directory, time_created, time_updated, version FROM session_v2
        WHERE parent_id IS NULL AND (
            ?1 IS NULL OR time_updated < ?1 OR (time_updated = ?1 AND id > ?2)
        )
        ORDER BY time_updated DESC, id LIMIT ?3
    ) AS page ORDER BY time_updated DESC, id";

const FIRST_USER_QUERY: &str = "
    SELECT id, data FROM session_message INDEXED BY session_message_session_type_seq_idx
    WHERE session_id = ?1 AND type = 'user' ORDER BY seq LIMIT 1";

pub const USER_TEXT_PARTS_QUERY: &str = "
    SELECT data FROM session_part
    WHERE session_id = ?1 AND message_id = ?2 AND type = 'text' ORDER BY ordinal";

fn first_user_text(conn: &rusqlite::Connection, session: &str) -> rusqlite::Result<Option<String>> {
    let first = conn
        .prepare_cached(FIRST_USER_QUERY)?
        .query_row([session], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .optional()?;
    let Some((id, data)) = first else {
        return Ok(None);
    };
    // User prompts normally store text directly; content arrays can also be split into parts.
    let value = serde_json::from_str::<Value>(&data).unwrap_or(Value::Null);
    if let Some(text) = value["text"].as_str() {
        return Ok(Some(text.to_owned()));
    }
    if let Some(text) = text_content(&value["content"]) {
        return Ok(Some(text));
    }
    let mut parts = conn.prepare_cached(USER_TEXT_PARTS_QUERY)?;
    let mut rows = parts.query((session, id))?;
    let mut text = Vec::new();
    while let Some(row) = rows.next()? {
        let data: String = row.get(0)?;
        let part = serde_json::from_str::<Value>(&data).unwrap_or(Value::Null);
        if let Some(part) = part["text"].as_str() {
            text.push(part.to_owned());
        }
    }
    Ok((!text.is_empty()).then(|| text.join("\n")))
}

fn sessions(
    conn: &rusqlite::Connection,
    after: Cursor<'_>,
    limit: u16,
) -> crate::host_db::Result<Vec<Session>> {
    // SQLite's timestamps are signed. Every stored row is older than a cursor above i64::MAX.
    let time = after.and_then(|(time, _)| i64::try_from(time).ok());
    let id = after.map(|(_, id)| id);
    let tx = conn.unchecked_transaction()?;
    let mut stmt = tx.prepare(PAGE_QUERY)?;
    let rows = stmt.query_map((time, id, i64::from(limit) + 1), |row| {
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
    })?;
    let mut rows = rows.collect::<rusqlite::Result<Vec<_>>>()?;
    // The extra row only signals another page. Probe storage shapes only for returned chats.
    for row in rows.iter_mut().take(usize::from(limit)) {
        if classify(&tx, &row.session, row.writer_version.as_deref())?.is_none() {
            row.refuse(unproven_version());
        } else if let Some(reason) = media_blob(&tx, &row.session, row.writer_version.as_deref())? {
            row.refuse(reason);
        }
        if row.title.is_empty() {
            row.title = first_user_text(&tx, &row.session)?
                .as_deref()
                .and_then(clean_title)
                .unwrap_or_default();
        }
    }
    Ok(rows)
}

/// Thalamus knows how these stable OpenCode releases store messages and how to map their
/// parts to the numbers the model sees. Prereleases and other versions are unproven.
const PROVEN_RELEASES: [&str; 3] = ["2.4.", "2.5.", "2.6."];

pub fn classify_native(writer_version: Option<&str>) -> Result<(), Unsupported> {
    if writer_version.is_some_and(|version| {
        PROVEN_RELEASES.iter().any(|release| {
            version.strip_prefix(release).is_some_and(|patch| {
                !patch.is_empty() && patch.bytes().all(|byte| byte.is_ascii_digit())
            })
        })
    }) {
        Ok(())
    } else {
        Err(unproven_version())
    }
}

pub(in crate::runner::import) fn unproven_version() -> Unsupported {
    Unsupported::whole_session(Code::UnprovenVersion)
}

/// A session copied without its blob store cannot replay a `media:` attachment. Look
/// at the stored URIs, not the blob index: orphaned blob records and text that merely
/// mentions a reference do not prevent import.
pub(in crate::runner::import) fn media_blob(
    conn: &rusqlite::Connection,
    session: &str,
    writer_version: Option<&str>,
) -> rusqlite::Result<Option<Unsupported>> {
    // The creation version doesn't change when 2.6 appends to an older chat.
    if !writer_version.is_some_and(|version| version.starts_with("2.6."))
        && !conn.prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type='table' AND name='blob_ref_v2')",
        )?.query_row([], |row| row.get::<_, bool>(0))?
    {
        return Ok(None);
    }
    let mid = conn.prepare_cached("SELECT id FROM (
        SELECT message.id AS id FROM session_message AS message, json_tree(
            CASE WHEN instr(message.data, 'media:') > 0 AND json_valid(message.data) THEN message.data END
        ) AS node WHERE message.session_id = ?1 AND message.type IN ('user','assistant','compaction')
          AND node.key = 'uri' AND node.type = 'text'
          AND node.atom GLOB 'media:*' AND (
            node.path GLOB '$.files[[]*[]]' OR node.path GLOB '$.content[[]*[]].state.content[[]*[]]'
          )
        UNION ALL
        SELECT part.message_id FROM session_part AS part, json_tree(
            CASE WHEN instr(part.data, 'media:') > 0 AND json_valid(part.data) THEN part.data END
        ) AS node WHERE part.session_id = ?1 AND part.type = 'tool' AND node.key = 'uri'
          AND node.type = 'text' AND node.atom GLOB 'media:*' AND node.path GLOB '$.state.content[[]*[]]'
    ) LIMIT 1")?.query_row([session], |row| row.get::<_, String>(0)).optional()?;
    Ok(mid.map(|id| Unsupported {
        code: Code::OpenCodeMediaBlob,
        entry: Some(id),
    }))
}

#[derive(Clone, Copy)]
pub(in crate::runner::import) enum Family {
    Native,
    Converted,
}

fn stable_open_code_1(version: &str) -> bool {
    let Some((minor, patch)) = version.strip_prefix("1.").and_then(|v| v.split_once('.')) else {
        return false;
    };
    [minor, patch].into_iter().all(|component| {
        !component.is_empty()
            && component.bytes().all(|byte| byte.is_ascii_digit())
            && (component == "0" || !component.starts_with('0'))
    })
}

// Only inspect the row types that can carry the old fields. SQLite can stop at the
// first match and never returns transcript data to the listing or install caller.
// json_type distinguishes an absent field from a present JSON null.
const OLD_CONVERTER_SHAPE_QUERY: &str = "
    SELECT EXISTS (
        SELECT 1 FROM session_message
        WHERE session_id = ?1 AND type = 'compaction' AND CASE
            WHEN json_valid(data) THEN json_type(data, '$.recent') IS NOT NULL
            ELSE 1 END
        UNION ALL
        SELECT 1 FROM session_message AS message
        WHERE session_id = ?1 AND type = 'assistant' AND CASE
            WHEN json_valid(data) THEN EXISTS (
                SELECT 1 FROM json_each(message.data, '$.content') AS part
                WHERE CASE WHEN part.type = 'object' THEN
                    CASE json_extract(part.value, '$.type')
                        WHEN 'text' THEN json_type(part.value, '$.state') IS NOT NULL
                        WHEN 'reasoning' THEN json_type(part.value, '$.state') IS NOT NULL
                        WHEN 'tool' THEN json_type(part.value, '$.providerState') IS NOT NULL
                    END END
            ) ELSE 1 END
        UNION ALL
        SELECT 1 FROM session_part
        WHERE session_id = ?1 AND type IN ('text', 'reasoning', 'tool') AND CASE
            WHEN json_valid(data) THEN
                CASE WHEN type = 'tool' THEN json_type(data, '$.providerState') IS NOT NULL
                    ELSE json_type(data, '$.state') IS NOT NULL END
            ELSE 1 END
    )";

pub(in crate::runner::import) fn classify(
    conn: &rusqlite::Connection,
    session: &str,
    writer_version: Option<&str>,
) -> rusqlite::Result<Option<Family>> {
    if classify_native(writer_version).is_ok() {
        return Ok(Some(Family::Native));
    }
    if !writer_version.is_some_and(stable_open_code_1) {
        return Ok(None);
    }
    let old_shape: bool = conn
        .prepare_cached(OLD_CONVERTER_SHAPE_QUERY)?
        .query_row([session], |row| row.get(0))?;
    Ok((!old_shape).then_some(Family::Converted))
}
