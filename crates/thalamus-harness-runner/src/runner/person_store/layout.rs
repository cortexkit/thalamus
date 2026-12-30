use super::Error;
use rusqlite::Connection;
use std::collections::HashSet;
use std::path::{Path, PathBuf};

pub(super) struct Layout {
    pub event_counter: bool,
    pub legacy_blob: bool,
    pub blob_dir: Option<PathBuf>,
    pub compaction_query: String,
    pub session_metadata: bool,
}

impl Layout {
    pub(super) fn read(
        conn: &Connection,
        database: &Path,
        explicit_blobs: Option<&Path>,
    ) -> crate::host_db::Result<Self> {
        for (table, columns) in [
            (
                "session_v2",
                &[
                    "id",
                    "directory",
                    "parent_id",
                    "fork_session_id",
                    "fork_boundary",
                    "revert",
                    "version",
                ][..],
            ),
            (
                "session_message",
                &["id", "session_id", "type", "seq", "data"],
            ),
            (
                "session_part",
                &["session_id", "message_id", "ordinal", "type", "data"],
            ),
        ] {
            require_columns(conn, table, columns, false)?;
        }
        for (table, key, unique) in [
            ("session_v2", &["id"][..], true),
            ("session_message", &["id"][..], true),
            ("session_message", &["session_id", "seq"][..], true),
            (
                "session_part",
                &["session_id", "message_id", "ordinal"][..],
                false,
            ),
        ] {
            require_index(conn, table, key, unique)?;
        }
        let by_type = require_index(
            conn,
            "session_message",
            &["session_id", "type", "seq"],
            false,
        )?;
        // The layout check accepts stable column shapes under new index names.
        let by_type = by_type.replace('"', "\"\"");
        let compaction_query = format!(
            "SELECT id, seq, data FROM session_message INDEXED BY \"{by_type}\"
             WHERE session_id=?1 AND type='compaction' AND json_extract(data, '$.status')='completed'
             ORDER BY seq DESC LIMIT 1"
        );
        let event_counter =
            require_columns(conn, "event_sequence", &["aggregate_id", "seq"], true)?;
        let session_metadata = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('session_v2', 'main') WHERE name='metadata')",
            [],
            |row| row.get(0),
        )?;
        if event_counter {
            require_index(conn, "event_sequence", &["aggregate_id"], true)?;
        }
        let legacy_blob = require_columns(conn, "blob", &["hash", "data"], true)?;
        if legacy_blob {
            require_index(conn, "blob", &["hash"], true)?;
        }
        let blob_v2 = require_columns(conn, "blob_v2", &["hash"], true)?;
        if blob_v2 {
            require_index(conn, "blob_v2", &["hash"], false)?;
        }
        let blob_dir = if !blob_v2 {
            None
        } else if let Some(directory) = explicit_blobs {
            Some(directory.to_owned())
        } else {
            // OpenCode's default local database and its blob directory share the same data root.
            let path = database.canonicalize()?;
            path.parent().map(|directory| directory.join("blobs"))
        };
        Ok(Self {
            event_counter,
            legacy_blob,
            blob_dir,
            compaction_query,
            session_metadata,
        })
    }
}

fn require_columns(
    conn: &Connection,
    table: &str,
    required: &[&str],
    optional: bool,
) -> crate::host_db::Result<bool> {
    let mut statement = conn.prepare("SELECT name FROM pragma_table_info(?1, 'main')")?;
    let columns = statement
        .query_map([table], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<HashSet<_>>>()?;
    if columns.is_empty() {
        if optional {
            return Ok(false);
        }
        return Err(missing(format!("table {table}")));
    }
    for column in required {
        if !columns.contains(*column) {
            return Err(missing(format!("column {table}.{column}")));
        }
    }
    Ok(true)
}

fn require_index(
    conn: &Connection,
    table: &str,
    columns: &[&str],
    unique: bool,
) -> crate::host_db::Result<String> {
    let mut statement =
        conn.prepare("SELECT name, [unique] FROM pragma_index_list(?1, 'main') WHERE partial=0")?;
    let mut keys = conn.prepare("SELECT name FROM pragma_index_info(?1, 'main') ORDER BY seqno")?;
    let mut indexes = statement.query([table])?;
    while let Some(index) = indexes.next()? {
        if unique && !index.get::<_, bool>(1)? {
            continue;
        }
        let name: String = index.get(0)?;
        let key = keys
            .query_map([&name], |row| row.get::<_, Option<String>>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if (!unique || key.len() == columns.len())
            && key.len() >= columns.len()
            && key
                .iter()
                .take(columns.len())
                .map(Option::as_deref)
                .eq(columns.iter().copied().map(Some))
        {
            return Ok(name);
        }
    }
    Err(missing(format!("index {table}({})", columns.join(", "))))
}

fn missing(detail: String) -> crate::Error {
    Error::new("opencode_layout_unsupported", format!("missing {detail}")).into()
}
