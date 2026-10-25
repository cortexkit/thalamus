use std::path::Path;
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, OptionalExtension};
use sha2::{Digest, Sha256};

use super::{
    codec::{Cell, Row},
    fail, Config, Result,
};

pub const TABLES: [&str; 4] = ["session", "message", "part", "todo"];

const CLOSURE: &str = "WITH RECURSIVE closure(id) AS (
    SELECT id FROM session WHERE id=?1
    UNION SELECT s.id FROM session s JOIN closure c ON s.parent_id=c.id
)";

#[derive(Clone, Debug, PartialEq)]
pub struct Root {
    pub id: String,
    pub directory: String,
}

/// Installing imported rows into a stopped receiver validates one WAL snapshot.
/// Continuous backups instead release the WAL between pages and revisit writes
/// observed during a scan on their next poll.
pub(crate) struct Snapshot {
    pub conn: super::native::Reader,
    pub format: String,
    pub(super) short: bool,
}

impl Snapshot {
    pub fn open(config: &Config) -> Result<Self> {
        Self::open_mode(config, false)
    }

    pub fn open_short(config: &Config) -> Result<Self> {
        Self::open_mode(config, true)
    }

    fn open_mode(config: &Config, short: bool) -> Result<Self> {
        let conn = readonly_connection(config)?;
        if !short {
            conn.execute_batch("BEGIN DEFERRED;")?;
        }
        let format = conn.read(schema_format)?;
        Ok(Self {
            conn,
            format,
            short,
        })
    }

    pub fn compatible(&self, incoming: &str) -> Result<()> {
        if incoming != self.format {
            return fail("incompatible_version");
        }
        Ok(())
    }
}

pub(crate) fn readonly_connection(config: &Config) -> Result<super::native::Reader> {
    let guard = super::native::ReadGuard::capture(&config.database)?;
    let mut uri = readonly_uri(guard.path())?;
    // The live WAL presence check and SQLite open are not atomic: SQLite can
    // recreate companions if OpenCode removes them between these operations.
    // Validation rejects changes to their pair or identities. Closed reads
    // use immutable mode only after observing both absent, and validate again.
    if guard.immutable() {
        uri.push_str("&immutable=1");
    }
    #[cfg(test)]
    super::native::record_open();
    let conn = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(Duration::from_millis(config.busy_timeout_ms.min(30_000)))?;
    conn.execute_batch("PRAGMA query_only=ON; PRAGMA cache_size=-2048; PRAGMA temp_store=FILE;")?;
    super::native::Reader::opened(conn, guard)
}

impl Snapshot {
    pub fn source_version(&self, root: &Root) -> Result<String> {
        self.conn.read(|conn| Ok(conn.query_row(&format!("{CLOSURE} SELECT version FROM session WHERE id IN (SELECT id FROM closure) ORDER BY time_created DESC,id DESC LIMIT 1"), [&root.id], |r| r.get(0)).optional()?.unwrap_or_else(|| "unknown".to_owned())))
    }

    pub fn lookup(&self, reference: &str) -> Result<Option<Root>> {
        self.conn.read(|_| self.lookup_unchecked(reference))
    }
    fn lookup_unchecked(&self, reference: &str) -> Result<Option<Root>> {
        let mut statement = self
            .conn
            .prepare("SELECT id,directory FROM session WHERE parent_id IS NULL")?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            let root = Root {
                id: row.get(0)?,
                directory: row.get(1)?,
            };
            if reference_for(&root) == reference {
                return Ok(Some(root));
            }
        }
        Ok(None)
    }

    pub fn rows(
        &self,
        root: &Root,
        visit: impl FnMut(&str, String, Row) -> Result<()>,
    ) -> Result<()> {
        self.conn.read(|_| self.rows_unchecked(root, visit))
    }
    fn rows_unchecked(
        &self,
        root: &Root,
        mut visit: impl FnMut(&str, String, Row) -> Result<()>,
    ) -> Result<()> {
        if self.short {
            return self.rows_short(root, &mut visit);
        }
        for table in TABLES {
            let owner = if table == "session" {
                "id"
            } else {
                "session_id"
            };
            // Todo has a composite key, not an id. Its timestamp still comes first.
            let order = if table == "todo" {
                "time_created,session_id,position"
            } else {
                "time_created,id"
            };
            let sql = format!("{CLOSURE} SELECT * FROM {table} WHERE {owner} IN (SELECT id FROM closure) ORDER BY {order}");
            let mut statement = self.conn.prepare(&sql)?;
            let columns: Vec<String> = statement
                .column_names()
                .iter()
                .map(|s| (*s).to_owned())
                .collect();
            let mut rows = statement.query([&root.id])?;
            while let Some(raw) = rows.next()? {
                let mut row = Row::new();
                for (index, name) in columns.iter().enumerate() {
                    row.insert(name.clone(), Cell::from_sql(raw.get_ref(index)?));
                }
                visit(table, key(table, &row)?, row)?;
            }
        }
        Ok(())
    }

    fn rows_short(
        &self,
        root: &Root,
        visit: &mut impl FnMut(&str, String, Row) -> Result<()>,
    ) -> Result<()> {
        let mut after = String::new();
        loop {
            let ids = {
                let mut stmt = self.conn.prepare(&format!(
                    "{CLOSURE} SELECT id FROM closure WHERE id>?2 ORDER BY id LIMIT 32"
                ))?;
                let rows = stmt.query_map([&root.id, &after], |r| r.get::<_, String>(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            };
            if ids.is_empty() {
                break;
            }
            after = ids.last().unwrap().clone();
            for id in ids {
                for table in TABLES {
                    let owner = if table == "session" {
                        "id"
                    } else {
                        "session_id"
                    };
                    let mut next = 0i64;
                    let mut next_time = i64::MIN;
                    let mut next_id = String::new();
                    loop {
                        // Release the live WAL read before hashing or writing local state.
                        let page = {
                            let sql = if table == "message" {
                                "SELECT rowid,* FROM message WHERE session_id=?1 AND (time_created,id)>(?2,?3) ORDER BY time_created,id LIMIT 8".to_owned()
                            } else {
                                format!("SELECT rowid,* FROM {table} WHERE {owner}=?1 AND rowid>?2 AND ?3 IS NOT NULL ORDER BY rowid LIMIT 8")
                            };
                            let mut stmt = self.conn.prepare(&sql)?;
                            let names: Vec<_> = stmt
                                .column_names()
                                .iter()
                                .skip(1)
                                .map(|s| s.to_string())
                                .collect();
                            let rows = stmt.query_map(
                                rusqlite::params![
                                    id,
                                    if table == "message" { next_time } else { next },
                                    next_id
                                ],
                                |r| {
                                    let mut row = Row::new();
                                    for (i, name) in names.iter().enumerate() {
                                        row.insert(name.clone(), Cell::from_sql(r.get_ref(i + 1)?));
                                    }
                                    Ok((r.get::<_, i64>(0)?, row))
                                },
                            )?;
                            rows.collect::<rusqlite::Result<Vec<_>>>()?
                        };
                        if page.is_empty() {
                            break;
                        }
                        for (rowid, row) in page {
                            next = rowid;
                            if table == "message" {
                                let Some(Cell::Integer(time)) = row.get("time_created") else {
                                    return fail("invalid_message_timestamp");
                                };
                                next_time = *time;
                                next_id = row.get("id").ok_or("missing row id")?.text()?.to_owned();
                            }
                            visit(table, key(table, &row)?, row)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    pub fn any_status(
        &self,
        root: &Root,
        status: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<bool> {
        self.conn.read(|_| self.any_status_unchecked(root, status))
    }
    fn any_status_unchecked(
        &self,
        root: &Root,
        status: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<bool> {
        let mut statement = self
            .conn
            .prepare(&format!("{CLOSURE} SELECT id FROM closure"))?;
        let mut rows = statement.query([&root.id])?;
        while let Some(row) = rows.next()? {
            if status.contains_key(&row.get::<_, String>(0)?) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn crash_open(&self, root: &Root) -> Result<bool> {
        self.conn.read(|_| self.crash_open_unchecked(root))
    }
    fn crash_open_unchecked(&self, root: &Root) -> Result<bool> {
        let mut statement = self
            .conn
            .prepare(&format!("{CLOSURE} SELECT id FROM closure"))?;
        let mut rows = statement.query([&root.id])?;
        while let Some(row) = rows.next()? {
            let id: String = row.get(0)?;
            let data: Option<String> = self.conn.query_row(
                "SELECT data FROM message WHERE session_id=?1 AND json_extract(data,'$.role')='assistant' ORDER BY time_created DESC,id DESC LIMIT 1",
                [&id], |row| row.get(0),
            ).optional()?;
            if let Some(data) = data {
                let data: serde_json::Value = serde_json::from_str(&data)?;
                if data["time"]["completed"].is_null()
                    && data["finish"].is_null()
                    && data["error"].is_null()
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

/// Column-schema digest v1: domain bytes, table count u64be, then each table in
/// TABLES order. A table is its length-prefixed name, column count u64be, and
/// columns in PRAGMA cid order. A column is length-prefixed name and declared
/// type, not-null i64be, default presence byte (0 absent, 1 + length-prefixed
/// exact SQL text), and primary-key position i64be. Lengths are u64be UTF-8 byte
/// counts. Indexes, extra tables, migrations and stored JSON shapes are excluded.
pub(crate) fn schema_format(conn: &Connection) -> Result<String> {
    let mut hash = Sha256::new();
    hash.update(b"oc-schema-columns-v1\0");
    hash.update((TABLES.len() as u64).to_be_bytes());
    for table in TABLES {
        let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
        let columns = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, i64>(5)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if columns.is_empty() {
            return fail("incompatible_version");
        }
        schema_field(&mut hash, table);
        hash.update((columns.len() as u64).to_be_bytes());
        for (name, declared_type, not_null, default, primary_key) in columns {
            schema_field(&mut hash, &name);
            schema_field(&mut hash, &declared_type);
            hash.update(not_null.to_be_bytes());
            match default {
                None => hash.update([0]),
                Some(default) => {
                    hash.update([1]);
                    schema_field(&mut hash, &default);
                }
            }
            hash.update(primary_key.to_be_bytes());
        }
    }
    Ok(format!(
        "opencode-v1-rows:{}:{:x}",
        super::codec::FRAMING_VERSION,
        hash.finalize()
    ))
}

fn schema_field(hash: &mut Sha256, value: &str) {
    hash.update((value.len() as u64).to_be_bytes());
    hash.update(value.as_bytes());
}

/// The agent-data reference of an OpenCode root session: the frozen folder-based reference
/// head backup and agent data share, never the runner's session reference.
pub fn reference_for(root: &Root) -> String {
    thalamus_harness::frozen_ref::frozen_ref("opencode", &root.directory, &root.id)
}

pub(crate) fn key(table: &str, row: &Row) -> Result<String> {
    if !TABLES.contains(&table) {
        return fail("invalid row table");
    }
    if table == "todo" {
        match (row.get("session_id"), row.get("position")) {
            (Some(Cell::Text(id)), Some(Cell::Integer(position))) => {
                Ok(serde_json::to_string(&(id, position))?)
            }
            _ => fail("invalid todo key"),
        }
    } else {
        Ok(row.get("id").ok_or("missing row id")?.text()?.to_owned())
    }
}

pub(crate) fn escape(value: &[u8]) -> String {
    let mut result = String::new();
    for &byte in value {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            result.push(byte as char);
        } else {
            result.push_str(&format!("%{byte:02X}"));
        }
    }
    result
}

fn readonly_uri(path: &Path) -> Result<String> {
    let path = if path.is_absolute() {
        path.to_owned()
    } else {
        std::env::current_dir()?.join(path)
    };
    Ok(format!(
        "file:{}?mode=ro",
        escape(path.to_str().ok_or("non-UTF-8 database path")?.as_bytes())
    ))
}
