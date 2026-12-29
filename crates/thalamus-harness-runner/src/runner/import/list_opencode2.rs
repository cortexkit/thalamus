use super::{
    clean_title, decode_session_row, opencode1, source_root, text_content, Code, Cursor, Page,
    Session, State, Unsupported,
};
use crate::{
    host_db,
    runner::{host::ServerRole, import::marked_message},
    sqlite_integer::read_u64,
};
use rusqlite::OptionalExtension;
use serde_json::Value;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

pub(in crate::runner::import) fn location() -> Option<PathBuf> {
    Some(
        source_root("XDG_DATA_HOME", Path::new(".local/share"))?
            .join("opencode")
            .join("opencode.db"),
    )
}

/// List candidates by writer version. Install checks the full storage shape of
/// converted OpenCode 1 chats; listing reads message bodies only for title fallback.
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
    match open_store(&path).and_then(|db| db.read(|conn| sessions(conn, after, limit))) {
        Ok(mut rows) => {
            let limit = usize::from(limit);
            let has_more = rows.len() > limit;
            rows.truncate(limit);
            Page::new(location, 0, rows, has_more)
        }
        Err(_) => Page::empty(location, State::Unreadable),
    }
}

/// Open a person's store. OpenCode 2 before its first release kept every part inside its
/// message and had no table for parts. An empty one in its place reads the same: a release
/// that opens such a store adds the table and leaves the messages as they are.
pub(in crate::runner::import) fn open_store(path: &Path) -> host_db::Result<host_db::Reader> {
    host_db::open_readonly_with(path, |conn| {
        let has_parts: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE name='session_part')",
            [],
            |row| row.get(0),
        )?;
        if !has_parts {
            conn.execute_batch(
                "CREATE TEMP TABLE session_part (message_id TEXT, session_id TEXT, ordinal INTEGER,
                    type TEXT, time_created INTEGER, time_updated INTEGER, data TEXT)",
            )?;
        }
        Ok(())
    })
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

#[cfg(windows)]
fn same_inode(path: &Path, own: &Path) -> bool {
    let identity =
        |path: &Path| thalamus_harness::files::volume_identity(&std::fs::File::open(path)?);
    match (identity(path), identity(own)) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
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

/// The count of [`PAGE_QUERY`], for one chat.
const COUNT_QUERY: &str = "
    SELECT COUNT(*) FROM session_message INDEXED BY session_message_session_type_seq_idx
    WHERE session_id = ?1 AND type IN ('user', 'assistant')";

const FIRST_USER_QUERY: &str = "
    SELECT id, data, seq FROM session_message INDEXED BY session_message_session_type_seq_idx
    WHERE session_id = ?1 AND type = 'user' ORDER BY seq LIMIT 1";

pub const USER_TEXT_PARTS_QUERY: &str = "
    SELECT data FROM session_part
    WHERE session_id = ?1 AND message_id = ?2 AND type = 'text' ORDER BY ordinal";

const COMPACTIONS_QUERY: &str = "
    SELECT id, data, seq FROM session_message INDEXED BY session_message_session_type_seq_idx
    WHERE session_id = ?1 AND type = 'compaction' ORDER BY seq";

/// The person's messages that the store has as compactions, because the Magic Context plugin
/// had marked them: `data` and place of each. An import takes them in as the person's again.
/// It also takes in those that the store has no row of ([`marked_message::lost`]). The list's
/// count leaves these out: finding them takes a look at every message of every listed chat.
fn marked_messages(
    conn: &rusqlite::Connection,
    session: &str,
) -> rusqlite::Result<Vec<(String, i64)>> {
    let mut query = conn.prepare_cached(COMPACTIONS_QUERY)?;
    let mut rows = query.query([session])?;
    let mut found = Vec::new();
    while let Some(row) = rows.next()? {
        let (id, data): (String, String) = (row.get(0)?, row.get(1)?);
        if let Some(original) = marked_message::original(conn, session, &id, &data)? {
            found.push((original, row.get(2)?));
        }
    }
    Ok(found)
}

/// The text of the person's first message. `marked` is the first of the chat's
/// [`marked_messages`], `lost` the first that only OpenCode 1's tables have.
pub(super) fn first_user_text(
    conn: &rusqlite::Connection,
    session: &str,
    marked: Option<(String, i64)>,
    lost: Option<marked_message::Lost>,
) -> rusqlite::Result<Option<String>> {
    let first = conn
        .prepare_cached(FIRST_USER_QUERY)?
        .query_row([session], |row| {
            Ok((
                row.get::<_, String>(0)?,
                (row.get::<_, String>(1)?, row.get::<_, i64>(2)?),
            ))
        })
        .optional()?;
    let marked = marked.map(|marked| (String::new(), marked));
    let lost = lost.map(|lost| (lost.id, (lost.data, lost.before.unwrap_or(i64::MAX))));
    // A lost message stood before the row that its place names, so it goes first.
    let first = lost
        .into_iter()
        .chain(first)
        .chain(marked)
        .min_by_key(|row| row.1 .1);
    let Some((id, (data, _))) = first else {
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
    // More statements than the connection keeps ready by itself are run for each chat of a page.
    conn.set_prepared_statement_cache_capacity(32);
    let tx = conn.unchecked_transaction()?;
    if opencode1::is_store(&tx)? {
        return Ok(opencode1::sessions(&tx, time, id, limit)?);
    }
    let shared = opencode1::is_shared(&tx)?;
    let mut rows = if shared {
        opencode1::shared_sessions(&tx, time, id, limit)?
    } else {
        tx.prepare(PAGE_QUERY)?
            .query_map((time, id, i64::from(limit) + 1), decode_session_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    let indexed_blobs: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND tbl_name='blob_ref_v2'
         AND name='blob_ref_v2_session_seq_idx')",
        [],
        |r| r.get(0),
    )?;
    let has_old_tables = marked_message::has_old_tables(&tx)?;
    // The extra row only signals another page; it does not need a title or classification.
    for row in rows.iter_mut().take(usize::from(limit)) {
        if row.origin != opencode1::Origin::OpenCode2 {
            continue;
        }
        if shared {
            row.message_count = tx
                .prepare_cached(COUNT_QUERY)?
                .query_row([&row.session], |count| read_u64(count, 0))?;
        }
        if candidate_family(row.writer_version.as_deref()).is_none() {
            row.refuse(unproven_version());
        } else if indexed_blobs {
            if let Some(reason) = first_blob(&tx, &row.session)? {
                row.refuse(reason);
            }
        }
        let marked = if has_old_tables {
            marked_messages(&tx, &row.session)?
        } else {
            Vec::new()
        };
        row.message_count += marked.len() as u64;
        if row.title.is_empty() {
            let lost = if has_old_tables {
                marked_message::lost(&tx, &row.session)?.into_iter().next()
            } else {
                None
            };
            row.title = first_user_text(&tx, &row.session, marked.into_iter().next(), lost)?
                .as_deref()
                .and_then(clean_title)
                .unwrap_or_default();
        }
    }
    Ok(rows)
}

/// Thalamus knows how these stable OpenCode releases store messages and how to map their
/// parts to the numbers the model sees. Prereleases and other versions are unproven.
const PROVEN_RELEASES: [&str; 4] = ["2.4.", "2.5.", "2.6.", "2.7."];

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

/// A 2.6 writer can add attachments to an older chat without changing its version.
/// Check just the first indexed message here. A missing or stale reference is not
/// proof either way: preparation checks every message as it copies the selected chat.
fn first_blob(conn: &rusqlite::Connection, session: &str) -> rusqlite::Result<Option<Unsupported>> {
    let mid = conn
        .prepare_cached(
            "SELECT message_id FROM blob_ref_v2 INDEXED BY blob_ref_v2_session_seq_idx
             WHERE session_id=?1 ORDER BY seq LIMIT 1",
        )?
        .query_row([session], |r| r.get::<_, String>(0))
        .optional()?;
    let Some(mid) = mid else {
        return Ok(None);
    };
    let mut query = conn.prepare_cached(
        "SELECT data FROM session_message WHERE session_id=?1 AND id=?2
         UNION ALL SELECT data FROM session_part WHERE session_id=?1 AND message_id=?2 AND type='tool'",
    )?;
    let mut rows = query.query((session, &mid))?;
    while let Some(row) = rows.next()? {
        let data: String = row.get(0)?;
        if serde_json::from_str::<Value>(&data).is_ok_and(|value| references_blob(&value)) {
            return Ok(Some(blob_refusal(mid)));
        }
    }
    Ok(None)
}

pub(in crate::runner::import) fn references_blob(value: &Value) -> bool {
    let files = |items: &Value| {
        items.as_array().is_some_and(|items| {
            items.iter().any(|item| {
                item["uri"]
                    .as_str()
                    .is_some_and(|uri| uri.starts_with("media:"))
            })
        })
    };
    let tool = |part: &Value| files(&part["state"]["content"]);
    files(&value["files"])
        || tool(value)
        || value["content"]
            .as_array()
            .is_some_and(|parts| parts.iter().any(tool))
}

pub(in crate::runner::import) fn blob_refusal(id: String) -> Unsupported {
    Unsupported {
        code: Code::OpenCodeMediaBlob,
        entry: Some(id),
    }
}

#[derive(Clone, Copy)]
pub(in crate::runner::import) enum Family {
    Native,
    Converted,
}

pub(in crate::runner::import) fn stable_open_code_1(version: &str) -> bool {
    let Some((minor, patch)) = version.strip_prefix("1.").and_then(|v| v.split_once('.')) else {
        return false;
    };
    [minor, patch].into_iter().all(|component| {
        !component.is_empty()
            && component.bytes().all(|byte| byte.is_ascii_digit())
            && (component == "0" || !component.starts_with('0'))
    })
}

pub(in crate::runner::import) fn candidate_family(writer_version: Option<&str>) -> Option<Family> {
    if classify_native(writer_version).is_ok() {
        Some(Family::Native)
    } else {
        writer_version
            .is_some_and(stable_open_code_1)
            .then_some(Family::Converted)
    }
}
