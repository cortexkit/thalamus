use std::{path::Path, time::Duration};

use rusqlite::{params, params_from_iter, Connection, OpenFlags, OptionalExtension};

use super::{fail, scan, Cell, Diverged, Engine, Record, Result, Row, Staged};

#[cfg(test)]
thread_local! {
    pub(super) static LOCK_WINDOW: std::cell::Cell<Duration> = const { std::cell::Cell::new(Duration::ZERO) };
}

impl Engine {
    /// Refuse an answering server, then hold SQLite's exclusive lock through
    /// installation so an existing or newly launching receiver cannot interleave.
    pub async fn activate(&self, staged: &Staged) -> Result<()> {
        if super::http::answers(&self.config.server_url).await? {
            return fail("receiver_busy");
        }
        self.install(staged).map_err(|e| {
            if matches!(e.downcast_ref::<rusqlite::Error>(),Some(rusqlite::Error::SqliteFailure(code,_)) if matches!(code.code,rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)) {
                crate::Error::from("receiver_busy: database writer admission failed")
            } else {e}
        })?;
        self.confirm_activation(staged)
    }

    pub(crate) fn receiver_readable(&self) -> Result<()> {
        // Preflight is advisory. The exclusive writer repeats schema and
        // divergence checks before it installs any received rows.
        let reader = scan::readonly_connection(&self.config)?;
        reader.read(|conn| scan::schema_format(conn).map(|_| ()))
    }

    fn receiver_connection(&self) -> Result<Connection> {
        let conn = Connection::open_with_flags(
            &self.config.database,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(Duration::from_millis(self.config.busy_timeout_ms.min(500)))?;
        // In WAL mode BEGIN EXCLUSIVE alone allows idle connections to remain
        // attached. Exclusive locking mode excludes them and keeps new connections
        // out until this connection closes, including after COMMIT.
        conn.execute_batch("PRAGMA foreign_keys=ON; PRAGMA locking_mode=EXCLUSIVE; PRAGMA cache_size=-2048; PRAGMA temp_store=FILE; BEGIN EXCLUSIVE;")?;
        // In exclusive WAL mode SQLite keeps the WAL index in memory, not in
        // the database's -shm file. Admission above excludes other connections.
        // Remove the unused -shm file while that exclusive lock is still held;
        // otherwise SQLite can delete WAL on close but leave a lone stale SHM.
        let mut shm = std::fs::canonicalize(&self.config.database)?.into_os_string();
        shm.push("-shm");
        match std::fs::remove_file(Path::new(&shm)) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        Ok(conn)
    }

    pub(super) fn install(&self, staged: &Staged) -> Result<()> {
        self.install_checked(staged, |_| Ok(()))
    }

    pub(super) fn install_checked(
        &self,
        staged: &Staged,
        admitted: impl FnOnce(&Connection) -> Result<()>,
    ) -> Result<()> {
        let durable = Staged::open(&staged.path)?;
        if durable.cut != staged.cut || durable.end_offset != staged.end_offset {
            return fail("staged cut changed");
        }
        let native = NativeFold::prepare(self, &durable)?;
        let conn = self.receiver_connection()?;
        #[cfg(test)]
        let acquired = std::time::Instant::now();
        admitted(&conn)?;
        let snapshot = scan::Snapshot {
            format: scan::schema_format(&conn)?,
            short: false,
            conn: super::native::Reader::exclusive_writer(conn),
        };
        snapshot.compatible(&staged.cut.format)?;
        let previous = self.index(&staged.cut.reference)?;
        let same = previous
            .as_ref()
            .is_some_and(|p| p.cut_id == staged.cut.cut_id && p.end_offset == staged.end_offset);
        if !same
            && (previous.as_ref().map(|p| p.cut_id.as_str()) != staged.cut.base_cut.as_deref()
                || previous.as_ref().map_or(0, |p| p.end_offset) != staged.cut.start_offset)
        {
            return fail("local_advanced");
        }
        snapshot.conn.execute(
            "ATTACH DATABASE ?1 AS incoming",
            [native.path.to_str().ok_or("non-UTF-8 staging path")?],
        )?;
        snapshot
            .conn
            .execute_batch("CREATE TEMP TABLE moved AS SELECT * FROM incoming.moved;")?;
        validate_projects(&snapshot.conn)?;
        let root = &native.root;
        // OpenCode rows may have committed before the module store recorded the
        // activation. Compare installed content with staging so that retry can
        // confirm the cut without deleting and reinstalling already-equal rows.
        if !matches_fold(&snapshot, &durable, root)? {
            if self.diverged_snapshot(&snapshot, &durable.cut)? != Diverged::AtCut {
                return fail("local_advanced");
            }
            if let Some(local) = snapshot.lookup(&durable.cut.reference)? {
                delete_closure(&snapshot.conn, &local.id)?;
            }
            insert_native(&snapshot.conn)?;
        }
        snapshot.conn.execute_batch("COMMIT")?;
        #[cfg(test)]
        LOCK_WINDOW.set(acquired.elapsed());
        Ok(())
    }

    /// Records the activated cut in the store, then its hashes in the scan
    /// cache, so the cache is never ahead of the store. A retry after a crash
    /// between them finds the cut recorded and writes only the hashes.
    fn confirm_activation(&self, staged: &Staged) -> Result<()> {
        self.connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let previous = super::index(&tx, &staged.cut.reference)?;
            // Only the preparation that recorded this cut: same cut id (a UUID
            // minted per preparation), length and format. Any other fold falls
            // through to the base check and is refused as stale.
            if previous.as_ref().is_some_and(|p| {
                p.cut_id == staged.cut.cut_id
                    && p.end_offset == staged.end_offset
                    && p.format == staged.cut.format
            }) {
                return Ok(());
            }
            if previous.as_ref().map(|p| p.cut_id.as_str()) != staged.cut.base_cut.as_deref()
                || previous.as_ref().map_or(0, |p| p.end_offset) != staged.cut.start_offset
            {
                return fail("stale_preparation");
            }
            tx.execute(
                "INSERT OR REPLACE INTO oc_rows_cut VALUES (?1,?2,?3,?4)",
                params![
                    staged.cut.reference,
                    staged.cut.cut_id,
                    i64::try_from(staged.end_offset)?,
                    staged.cut.format
                ],
            )?;
            tx.commit()?;
            Ok(())
        })?;
        super::scan_file::crash_point("activation_store_committed")?;
        self.connection(|conn| {
            if super::scan_file::tag(conn, &staged.cut.reference)?.as_deref()
                == Some(staged.cut.cut_id.as_str())
            {
                return Ok(());
            }
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                "DELETE FROM scan.oc_rows_hash WHERE ref=?1",
                [&staged.cut.reference],
            )?;
            staged.visit(|record| {
                if let Record::Row {
                    table,
                    key,
                    mut row,
                    ..
                } = record
                {
                    unarchive(&table, &mut row);
                    tx.execute(
                        "INSERT INTO scan.oc_rows_hash VALUES (?1,?2,?3,?4)",
                        params![staged.cut.reference, table, key, super::row_hash(&row)],
                    )?;
                }
                Ok(())
            })?;
            super::scan_file::set_tag(&tx, &staged.cut.reference, &staged.cut.cut_id)?;
            tx.commit()?;
            Ok(())
        })
    }
}

fn unarchive(table: &str, row: &mut Row) {
    if table == "session" {
        row.insert("time_archived".into(), Cell::Null);
    }
}

struct NativeFold {
    path: std::path::PathBuf,
    root: scan::Root,
}

impl NativeFold {
    fn prepare(engine: &Engine, staged: &Staged) -> Result<Self> {
        let snapshot = scan::Snapshot::open(&engine.config)?;
        snapshot.compatible(&staged.cut.format)?;
        let path = engine.scratch("native.db");
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        let mut native = Self {
            path,
            root: scan::Root {
                id: String::new(),
                directory: String::new(),
            },
        };
        let mut conn = Connection::open(&native.path)?;
        conn.execute_batch(
            "PRAGMA cache_size=-2048; PRAGMA temp_store=FILE; PRAGMA journal_mode=DELETE;",
        )?;
        for table in scan::TABLES {
            let columns = snapshot
                .conn
                .prepare(&format!("SELECT * FROM {table} LIMIT 0"))?;
            // No affinity or constraints in scratch: retain each SQLite storage
            // class verbatim, and let the receiver enforce its own constraints.
            let names = columns
                .column_names()
                .iter()
                .map(|name| quote(name))
                .collect::<Vec<_>>()
                .join(",");
            conn.execute_batch(&format!("CREATE TABLE {table} ({names});"))?;
        }
        let tx = conn.transaction()?;
        native.root = validate_fold(&tx, staged)?;
        insert_fold(&tx, staged)?;
        tx.execute_batch("CREATE TABLE main.moved AS SELECT * FROM temp.moved;")?;
        tx.commit()?;
        Ok(native)
    }
}

impl Drop for NativeFold {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn insert_native(conn: &Connection) -> Result<()> {
    for table in ["session", "message", "part", "todo"] {
        let columns = conn.prepare(&format!("SELECT * FROM main.{table} LIMIT 0"))?;
        let names = columns
            .column_names()
            .iter()
            .map(|name| quote(name))
            .collect::<Vec<_>>()
            .join(",");
        let order = if table == "session" {
            " ORDER BY (WITH RECURSIVE tree(id,depth) AS (SELECT id,0 FROM incoming.moved WHERE parent IS NULL UNION ALL SELECT m.id,t.depth+1 FROM incoming.moved m JOIN tree t ON m.parent=t.id) SELECT depth FROM tree WHERE tree.id=session.id),id"
        } else {
            ""
        };
        conn.execute(
            &format!(
                "INSERT INTO main.{table} ({names}) SELECT {names} FROM incoming.{table}{order}"
            ),
            [],
        )?;
    }
    Ok(())
}

fn validate_fold(conn: &Connection, staged: &Staged) -> Result<scan::Root> {
    conn.execute_batch("CREATE TEMP TABLE moved(id TEXT PRIMARY KEY,parent TEXT,project TEXT,directory TEXT); CREATE TEMP TABLE moved_message(id TEXT PRIMARY KEY,session_id TEXT);")?;
    staged.visit(|record| {
        if let Record::Row {
            table,
            key,
            hash,
            row,
        } = record
        {
            if scan::key(&table, &row)? != key || super::row_hash(&row) != hash {
                return fail("row key/hash mismatch");
            }
            let columns = conn.prepare(&format!("SELECT * FROM {table} LIMIT 0"))?;
            if columns.column_count() != row.len()
                || columns
                    .column_names()
                    .iter()
                    .any(|name| !row.contains_key(*name))
            {
                return fail("incompatible_version");
            }
            if table == "session" {
                conn.execute(
                    "INSERT INTO moved VALUES (?1,?2,?3,?4)",
                    params![
                        text(&row, "id")?,
                        nullable(&row, "parent_id")?,
                        text(&row, "project_id")?,
                        text(&row, "directory")?
                    ],
                )?;
            }
            if table == "message" {
                conn.execute(
                    "INSERT INTO moved_message VALUES (?1,?2)",
                    params![text(&row, "id")?, text(&row, "session_id")?],
                )?;
            }
        }
        Ok(())
    })?;
    let roots: i64 =
        conn.query_row("SELECT count(*) FROM moved WHERE parent IS NULL", [], |r| {
            r.get(0)
        })?;
    if roots != 1 {
        return fail("invalid session closure");
    }
    let root = conn.query_row(
        "SELECT id,directory FROM moved WHERE parent IS NULL",
        [],
        |r| {
            Ok(scan::Root {
                id: r.get(0)?,
                directory: r.get(1)?,
            })
        },
    )?;
    if scan::reference_for(&root) != staged.cut.reference {
        return fail("session ref mismatch");
    }
    let disconnected: bool = conn.query_row("WITH RECURSIVE tree(id) AS (SELECT id FROM moved WHERE parent IS NULL UNION SELECT m.id FROM moved m JOIN tree t ON m.parent=t.id) SELECT EXISTS(SELECT id FROM moved EXCEPT SELECT id FROM tree)", [], |r| r.get(0))?;
    if disconnected {
        return fail("invalid session closure");
    }
    staged.visit(|record| {
        if let Record::Row { table, row, .. } = record {
            if table != "session" {
                let exists: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM moved WHERE id=?1)",
                    [text(&row, "session_id")?],
                    |r| r.get(0),
                )?;
                if !exists {
                    return fail("row outside session closure");
                }
                if table == "part" {
                    let owner: bool = conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM moved_message WHERE id=?1 AND session_id=?2)",
                        params![text(&row, "message_id")?, text(&row, "session_id")?],
                        |r| r.get(0),
                    )?;
                    if !owner {
                        return fail("part outside message closure");
                    }
                }
            }
        }
        Ok(())
    })?;
    Ok(root)
}

fn validate_projects(conn: &Connection) -> Result<()> {
    let project_table: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='project')",
        [],
        |r| r.get(0),
    )?;
    if !project_table {
        return fail("missing_project: open the project in OpenCode on this Mac once, then stop OpenCode and retry");
    }
    let missing: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM moved m WHERE NOT EXISTS(SELECT 1 FROM project p WHERE p.id=m.project))", [], |r| r.get(0))?;
    if missing {
        return fail("missing_project: open the project in OpenCode on this Mac once, then stop OpenCode and retry");
    }
    Ok(())
}

fn matches_fold(snapshot: &scan::Snapshot, staged: &Staged, root: &scan::Root) -> Result<bool> {
    if snapshot.lookup(&staged.cut.reference)?.as_ref() != Some(root) {
        return Ok(false);
    }
    let fold = Connection::open_with_flags(&staged.path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let mut count = 0i64;
    let mut equal = true;
    snapshot.rows(root, |table, key, row| {
        count += 1;
        let bytes: Option<Vec<u8>> = fold
            .query_row(
                "SELECT row FROM fold WHERE table_name=?1 AND row_key=?2",
                params![table, key],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(bytes) = bytes {
            let mut expected: Row = serde_json::from_slice(&bytes)?;
            unarchive(table, &mut expected);
            equal &= row == expected;
        } else {
            equal = false;
        }
        Ok(())
    })?;
    let expected: i64 = fold.query_row("SELECT count(*) FROM fold", [], |r| r.get(0))?;
    Ok(equal && count == expected)
}

fn delete_closure(conn: &Connection, root: &str) -> Result<()> {
    conn.execute_batch("CREATE TEMP TABLE removed(id TEXT PRIMARY KEY,depth INTEGER);")?;
    conn.execute("WITH RECURSIVE tree(id,depth) AS (SELECT id,0 FROM session WHERE id=?1 UNION ALL SELECT s.id,t.depth+1 FROM session s JOIN tree t ON s.parent_id=t.id) INSERT INTO removed SELECT * FROM tree", [root])?;
    for table in ["todo", "part", "message"] {
        conn.execute(
            &format!("DELETE FROM {table} WHERE session_id IN (SELECT id FROM removed)"),
            [],
        )?;
    }
    let mut query = conn.prepare("SELECT id FROM removed ORDER BY depth DESC,id")?;
    let mut rows = query.query([])?;
    while let Some(row) = rows.next()? {
        conn.execute(
            "DELETE FROM session WHERE id=?1",
            [row.get::<_, String>(0)?],
        )?;
    }
    Ok(())
}

fn insert_fold(conn: &Connection, staged: &Staged) -> Result<()> {
    let fold = Connection::open_with_flags(&staged.path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let mut sessions = conn.prepare("WITH RECURSIVE tree(id,depth) AS (SELECT id,0 FROM moved WHERE parent IS NULL UNION ALL SELECT m.id,t.depth+1 FROM moved m JOIN tree t ON m.parent=t.id) SELECT id FROM tree ORDER BY depth,id")?;
    // Keep scratch insertion in the same order as receiver installation:
    // parents, then children, then messages and their parts. The receiver's
    // foreign keys and triggers, rather than scratch tables, enforce that order.
    let mut roots = sessions.query([])?;
    while let Some(root) = roots.next()? {
        let bytes: Vec<u8> = fold.query_row(
            "SELECT row FROM fold WHERE table_name='session' AND row_key=?1",
            [root.get::<_, String>(0)?],
            |r| r.get(0),
        )?;
        insert(conn, "session", serde_json::from_slice(&bytes)?)?;
    }
    for table in ["message", "part", "todo"] {
        let mut query =
            fold.prepare("SELECT row FROM fold WHERE table_name=?1 ORDER BY row_key")?;
        let mut rows = query.query([table])?;
        while let Some(row) = rows.next()? {
            insert(
                conn,
                table,
                serde_json::from_slice(&row.get::<_, Vec<u8>>(0)?)?,
            )?;
        }
    }
    Ok(())
}

fn insert(conn: &Connection, table: &str, mut row: Row) -> Result<()> {
    unarchive(table, &mut row);
    let names = row
        .keys()
        .map(|s| format!("\"{}\"", s.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(",");
    let placeholders = vec!["?"; row.len()].join(",");
    conn.execute(
        &format!("INSERT INTO {table} ({names}) VALUES ({placeholders})"),
        params_from_iter(row.values()),
    )?;
    Ok(())
}

fn text<'a>(row: &'a Row, name: &str) -> Result<&'a str> {
    row.get(name).ok_or("missing column")?.text()
}
fn nullable<'a>(row: &'a Row, name: &str) -> Result<Option<&'a str>> {
    match row.get(name) {
        Some(Cell::Null) => Ok(None),
        _ => Ok(Some(text(row, name)?)),
    }
}
