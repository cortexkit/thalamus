use super::{
    classify_opencode2, nonnegative_integer, source_root, Code, Cursor, Page, Session, State,
    Subagent, Unsupported,
};
use crate::{host_db, runner::host::ServerRole};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

pub(in crate::runner::import) fn location() -> Option<PathBuf> {
    Some(source_root("XDG_DATA_HOME", Path::new(".local/share"))?.join("opencode/opencode.db"))
}

pub(super) fn list(
    location: &Path,
    own_root: Option<&Path>,
    after: Cursor<'_>,
    limit: u16,
) -> Page {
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
const PAGE_QUERY: &str = "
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

fn sessions(
    conn: &rusqlite::Connection,
    after: Cursor<'_>,
    limit: u16,
) -> crate::host_db::Result<Vec<Session>> {
    // SQLite's timestamps are signed. Every stored row is older than a cursor above i64::MAX.
    let time = after.and_then(|(time, _)| i64::try_from(time).ok());
    let id = after.map(|(_, id)| id);
    let mut stmt = conn.prepare(PAGE_QUERY)?;
    let rows = stmt.query_map((time, id, i64::from(limit) + 1), |row| {
        let writer_version: Option<String> = row.get(5)?;
        let unsupported = classify_opencode2(writer_version.as_deref()).err();
        Ok(Session {
            session: row.get(0)?,
            title: row.get::<_, Option<String>>(1)?.unwrap_or_default(),
            folder: row.get::<_, Option<String>>(2)?.unwrap_or_default(),
            created_at_ms: nonnegative_integer(row, 3)?,
            updated_at_ms: nonnegative_integer(row, 4)?,
            writer_version,
            message_count: nonnegative_integer(row, 6)?,
            subagent: Subagent::No,
            supported: unsupported.is_none(),
            unsupported,
            installed: None,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// The OpenCode 2 releases whose chats import: those whose stored messages, and the
/// draft Magic Context 0.49 numbered its tags in, were compared with Thalamus's mapping on
/// a real server (2.4.x; 2.5.0's message schema and draft renderer are unchanged from
/// 2.4.6). A chat another release wrote is refused as unproven.
const PROVEN_RELEASES: [&str; 2] = ["2.4.", "2.5."];

pub(crate) fn classify(writer_version: Option<&str>) -> Result<(), Unsupported> {
    let supported = writer_version.is_some_and(|version| {
        PROVEN_RELEASES.iter().any(|release| {
            version.strip_prefix(release).is_some_and(|patch| {
                !patch.is_empty() && patch.bytes().all(|byte| byte.is_ascii_digit())
            })
        })
    });
    if supported {
        Ok(())
    } else {
        Err(Unsupported::whole_session(Code::UnprovenVersion))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    use serde_json::{json, Value};

    const SCHEMA: &str = "
        CREATE TABLE session_v2 (
            id TEXT PRIMARY KEY, parent_id TEXT, title TEXT, directory TEXT,
            time_created INTEGER, time_updated INTEGER, version TEXT
        );
        CREATE TABLE session_message (session_id TEXT, type TEXT, seq INTEGER, data TEXT);
        CREATE INDEX session_message_session_type_seq_idx ON session_message(session_id, type, seq);
        INSERT INTO session_v2 VALUES
            ('main_a', NULL, 'Example', '/work/a', 1, 200, '2.4.6'),
            ('main_b', NULL, NULL, '/work/b', 2, 200, '2.3.2'),
            ('pre', NULL, 'Prerelease', '/work/c', 3, 199, '2.4.6-alpha'),
            ('null', NULL, 'Unknown', '/work/d', 4, 198, NULL),
            ('future', NULL, 'Future', '/work/e', 5, 197, '2.6.0'),
            ('child', 'main_a', 'Child', '/work/f', 6, 201, '2.4.6');
        INSERT INTO session_message VALUES
            ('main_a', 'user', 1, '{}'),
            ('main_a', 'system', 2, '{}'),
            ('main_a', 'model-switched', 3, '{}'),
            ('main_a', 'assistant', 4, '{}'),
            ('main_a', 'location-switched', 5, 'not json');";

    #[test]
    fn import_list_opencode_classifies_by_proven_release() {
        for version in ["2.4.0", "2.4.6", "2.5.0", "2.5.12"] {
            assert!(classify(Some(version)).is_ok(), "{version}");
        }
        for version in [
            None,
            Some("2.3.2"),
            Some("2.4.6-alpha"),
            Some("2.5."),
            Some("2.6.0"),
        ] {
            assert!(classify(version).is_err(), "{version:?}");
        }
    }

    #[test]
    fn import_list_opencode_pages_main_sessions_without_reading_message_data() {
        let rig = tempfile::tempdir().unwrap();
        let db_path = rig.path().join("opencode.db");
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        let mut plan = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {PAGE_QUERY}"))
            .unwrap();
        let steps: Vec<String> = plan
            .query_map((None::<i64>, None::<String>, 2), |row| row.get(3))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert!(
            steps
                .iter()
                .any(|step| step.contains("COVERING INDEX session_message_session_type_seq_idx")),
            "{steps:?}"
        );

        let first = serde_json::to_value(list(&db_path, None, None, 1)).unwrap();
        assert_eq!(
            first["source"],
            json!({"state":"ok", "location":db_path, "skipped":0})
        );
        assert_eq!(
            first["sessions"],
            json!([{
                "session":"main_a", "title":"Example", "folder":"/work/a",
                "created_at_ms":1, "updated_at_ms":200, "message_count":2,
                "subagent":"no", "writer_version":"2.4.6", "supported":true,
                "unsupported":null, "installed":null
            }])
        );
        let (time, id): (u64, String) = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(first["next"].as_str().unwrap())
                .unwrap(),
        )
        .unwrap();
        let second = serde_json::to_value(list(&db_path, None, Some((time, &id)), 4)).unwrap();
        let rows = second["sessions"].as_array().unwrap();
        let ids: Vec<_> = rows
            .iter()
            .map(|r| r["session"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["main_b", "pre", "null", "future"]);
        assert_eq!(rows[0]["title"], "");
        assert_eq!(rows[2]["writer_version"], Value::Null);
        for row in rows {
            assert_eq!(row["supported"], false);
            assert_eq!(
                row["unsupported"],
                json!({"code":"unproven_version", "entry":null})
            );
        }
        assert_eq!(second["next"], Value::Null);
    }

    #[test]
    fn import_list_opencode_distinguishes_absent_own_and_unknown_databases() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("opencode.db");
        let state = |path| {
            serde_json::to_value(list(path, Some(root.path()), None, 1)).unwrap()["source"]["state"]
                .clone()
        };
        assert_eq!(state(&source), "none");
        std::fs::write(&source, "not sqlite").unwrap();
        assert_eq!(state(&source), "unreadable");
        std::fs::remove_file(&source).unwrap();
        rusqlite::Connection::open(&source)
            .unwrap()
            .execute("CREATE TABLE wrong_schema(id)", [])
            .unwrap();
        assert_eq!(state(&source), "unreadable");

        let own = root
            .path()
            .join("opencode2-server/data/opencode/opencode.db");
        std::fs::create_dir_all(own.parent().unwrap()).unwrap();
        std::fs::rename(&source, &own).unwrap();
        assert_eq!(state(&own), "none");
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&own, &source).unwrap();
            assert_eq!(state(&source), "none");
            std::fs::remove_file(&source).unwrap();
            std::fs::hard_link(&own, &source).unwrap();
            assert_eq!(state(&source), "none");
        }
    }
}
