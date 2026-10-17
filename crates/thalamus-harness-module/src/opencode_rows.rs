//! File-backed OpenCode v1 row logs with transactional stopped-receiver activation.
//!
//! Wire v1: `OCROWS\0\x01`, then a length-prefixed JSON Cut header, then
//! length-prefixed JSON Records (u64 big-endian byte lengths). Chunk boundaries
//! have no meaning to this format. Hashes use the independent row-hash v1
//! encoding documented on [`row_hash`]. The segment digest covers every byte,
//! including magic, header and frame lengths. endOffset counts complete segment
//! bytes cumulatively; cutId identifies the corresponding hash-map snapshot.
//! Format is `opencode-v1-rows:1:<schema digest>`, with equality as the gate.
//! Moves between installations whose four shipped tables differ in columns
//! refuse with `incompatible_version` by design. The digest covers columns only,
//! not JSON shapes inside message.data or part.data: rows carry their exact text,
//! so added optional fields are neither removed nor interpreted. Compatibility
//! relies on OpenCode 1.x JSON evolution adding only optional fields; this engine
//! does not verify that payload-level assumption. source_version is tracing
//! metadata, never a version gate.
//!
//! Memory is bounded by SQLite page caches plus a single row/frame, not session
//! size. Prepared hash maps live in the module store, never a Rust collection.
//! A long read transaction can retain WAL pages and delay checkpoint truncation.
//!
//! Configuration is optional and default-off: [`Engine::open`] with None does
//! nothing. Both paths and the server URL must be explicitly configured. No
//! HOME/XDG discovery is performed. Agent-data dispatch wiring is intentionally
//! left to the caller; staging does not imply safe activation.

mod activation;
mod codec;
mod http;
mod scan;
mod staging;

pub use codec::{row_hash, Cell, Record, Row, FRAMING_VERSION};
pub use scan::{reference_for, Root};
pub use staging::Staged;

use std::{
    fs::{File, OpenOptions},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use codec::{write_frame, DigestWriter, MAGIC};
use scan::Snapshot;

pub type Result<T> = std::result::Result<T, crate::Error>;

fn fail<T>(message: &str) -> Result<T> {
    Err(message.into())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub database: PathBuf,
    pub server_url: String,
    #[serde(default = "busy_timeout")]
    pub busy_timeout_ms: u64,
}

fn busy_timeout() -> u64 {
    1000
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cut {
    pub reference: String,
    pub cut_id: String,
    pub base_cut: Option<String>,
    pub start_offset: u64,
    pub format: String,
    pub source_version: String,
}

/// An immutable, closed file ready for a file-backed transport source.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Segment {
    pub path: PathBuf,
    pub length: u64,
    pub sha256: String,
}

impl Segment {
    pub fn reader(&self) -> Result<File> {
        Ok(File::open(&self.path)?)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Prepared {
    pub token: String,
    pub cut: Cut,
    pub segment: Segment,
    pub end_offset: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Index {
    pub cut_id: String,
    pub end_offset: u64,
    pub format: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Diverged {
    AtCut,
    Advanced,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Busy {
    Busy,
    Idle,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BusyResult {
    pub state: Busy,
    /// Advisory detail only; an unfinished stored turn does not block an idle server.
    pub reason: Option<&'static str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Release {
    pub enforced: bool,
    pub archived: bool,
}

pub struct Engine {
    pub(crate) store: Arc<SqliteStore>,
    config: Config,
    staging_directory: PathBuf,
}

impl Engine {
    pub(crate) fn scratch(&self, extension: &str) -> PathBuf {
        self.staging_directory
            .join(format!("opencode-{}.{}", uuid::Uuid::new_v4(), extension))
    }
    pub fn open(store: Arc<SqliteStore>, config: Option<Config>) -> Result<Option<Self>> {
        let Some(config) = config else {
            return Ok(None);
        };
        http::validate_url(&config.server_url)?;
        if store
            .migrate(
                "harness_opencode_rows",
                &[Migration {
                    version: 1,
                    statements: include_str!("opencode_rows/schema.sql"),
                }],
            )?
            .store_ahead()
        {
            return fail("opencode_rows_schema_ahead");
        }
        let store_path: String = store.with_conn(|conn| {
            conn.query_row(
                "SELECT file FROM pragma_database_list WHERE name='main'",
                [],
                |r| r.get(0),
            )
        })?;
        let staging_directory = Path::new(&store_path)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .ok_or("file-backed module store required")?
            .to_owned();
        Ok(Some(Self {
            store,
            config,
            staging_directory,
        }))
    }

    fn connection<T>(&self, operation: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        self.store
            .with_conn(|connection| Ok(operation(connection)))?
    }

    pub fn lookup(&self, reference: &str) -> Result<Root> {
        Snapshot::open(&self.config)?
            .lookup(reference)?
            .ok_or_else(|| "unknown_ref".into())
    }

    pub fn format(&self) -> Result<String> {
        Ok(Snapshot::open(&self.config)?.format)
    }

    pub fn index(&self, reference: &str) -> Result<Option<Index>> {
        self.connection(|conn| index(conn, reference))
    }

    /// The old index remains authoritative until commit(token). A failed write
    /// rolls back pending hashes too. The caller owns and can remove an aborted
    /// segment file; abort(token) also discards its durable preparation.
    pub fn prepare(&self, reference: &str, path: &Path) -> Result<Prepared> {
        let snapshot = Snapshot::open(&self.config)?;
        let root = snapshot.lookup(reference)?.ok_or("unknown_ref")?;
        let source_version = snapshot.source_version(&root)?;
        self.connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let previous = index(&tx, reference)?;
            if previous.as_ref().is_some_and(|p| p.format != snapshot.format) { return fail("incompatible_version"); }
            let token = uuid::Uuid::new_v4().to_string();
            let cut = Cut {reference: reference.to_owned(), cut_id: token.clone(), base_cut: previous.as_ref().map(|p| p.cut_id.clone()), start_offset: previous.as_ref().map_or(0, |p| p.end_offset), format: snapshot.format.clone(), source_version};
            let file = OpenOptions::new().write(true).create_new(true).open(path)?;
            let mut writer = DigestWriter { inner: BufWriter::new(file), length: 0, hash: Sha256::new() };
            writer.write_all(MAGIC)?;
            write_frame(&mut writer, &cut)?;
            {
                let mut old = tx.prepare("SELECT hash FROM oc_rows_hash WHERE ref=?1 AND table_name=?2 AND row_key=?3")?;
                let mut pending = tx.prepare("INSERT INTO oc_rows_pending(token,table_name,row_key,hash) VALUES (?1,?2,?3,?4)")?;
                snapshot.rows(&root, |table, key, row| {
                    let hash = row_hash(&row);
                    let prior: Option<String> = old.query_row(params![reference, table, key], |r| r.get(0)).optional()?;
                    pending.execute(params![token, table, key, hash])?;
                    if prior.as_deref() != Some(&hash) {
                        write_frame(&mut writer, &Record::Row {table: table.to_owned(), key, hash, row})?;
                    }
                    Ok(())
                })?;
            }
            {
                let mut missing = tx.prepare("SELECT table_name,row_key FROM oc_rows_hash h WHERE ref=?1 AND NOT EXISTS (SELECT 1 FROM oc_rows_pending p WHERE p.token=?2 AND p.table_name=h.table_name AND p.row_key=h.row_key) ORDER BY table_name,row_key")?;
                let mut rows = missing.query(params![reference, token])?;
                while let Some(row) = rows.next()? {
                    write_frame(&mut writer, &Record::Deleted {table: row.get(0)?, key: row.get(1)?, deleted: true})?;
                }
            }
            writer.flush()?;
            writer.inner.get_ref().sync_all()?;
            File::open(path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new(".")))?.sync_all()?;
            let segment = Segment {path: path.to_owned(), length: writer.length, sha256: format!("{:x}", writer.hash.finalize())};
            let end_offset = previous.map_or(0, |p| p.end_offset).checked_add(segment.length).ok_or("offset overflow")?;
            let end = i64::try_from(end_offset)?;
            tx.execute("INSERT INTO oc_rows_prepare(token,ref,cut_id,base_cut,end_offset,format,path,length,sha256) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)", params![token, reference, cut.cut_id, cut.base_cut, end, cut.format, path.to_str().ok_or("non-UTF-8 segment path")?, i64::try_from(segment.length)?, segment.sha256])?;
            tx.commit()?;
            Ok(Prepared {token, cut, segment, end_offset})
        })
    }

    /// Compare-and-swap prevents two exports prepared from the same cut from
    /// silently overwriting each other's committed index.
    pub fn commit(&self, token: &str) -> Result<()> {
        self.connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let (reference, base): (String, Option<String>) = tx.query_row("SELECT ref,base_cut FROM oc_rows_prepare WHERE token=?1", [token], |r| Ok((r.get(0)?, r.get(1)?)))?;
            if index(&tx, &reference)?.map(|p| p.cut_id) != base { return fail("stale_preparation"); }
            tx.execute("DELETE FROM oc_rows_hash WHERE ref=?1", [&reference])?;
            tx.execute("INSERT INTO oc_rows_hash SELECT ?1,table_name,row_key,hash FROM oc_rows_pending WHERE token=?2", params![reference, token])?;
            tx.execute("INSERT OR REPLACE INTO oc_rows_cut SELECT ref,cut_id,end_offset,format FROM oc_rows_prepare WHERE token=?1", [token])?;
            discard(&tx, token)?;
            tx.commit()?;
            Ok(())
        })
    }

    pub fn abort(&self, token: &str) -> Result<()> {
        self.connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            discard(&tx, token)?;
            tx.commit()?;
            Ok(())
        })
    }

    pub fn diverged(&self, incoming: &Cut) -> Result<Diverged> {
        let snapshot = Snapshot::open(&self.config)?;
        self.diverged_snapshot(&snapshot, incoming)
    }

    fn diverged_snapshot(&self, snapshot: &Snapshot, incoming: &Cut) -> Result<Diverged> {
        snapshot.compatible(&incoming.format)?;
        let Some(root) = snapshot.lookup(&incoming.reference)? else {
            return Ok(Diverged::AtCut);
        };
        self.connection(|conn| {
            let Some(previous) = index(conn, &incoming.reference)? else {
                return Ok(Diverged::Unknown);
            };
            if previous.format != incoming.format
                || incoming.base_cut.as_deref() != Some(&previous.cut_id)
                || incoming.start_offset != previous.end_offset
            {
                return Ok(Diverged::Advanced);
            }
            let mut advanced = false;
            let mut count = 0i64;
            let mut hashes = conn.prepare(
                "SELECT hash FROM oc_rows_hash WHERE ref=?1 AND table_name=?2 AND row_key=?3",
            )?;
            snapshot.rows(&root, |table, key, row| {
                count += 1;
                let expected: Option<String> = hashes
                    .query_row(params![incoming.reference, table, key], |r| r.get(0))
                    .optional()?;
                if expected.as_deref() != Some(&row_hash(&row)) {
                    advanced = true;
                }
                Ok(())
            })?;
            let prior_count: i64 = conn.query_row(
                "SELECT count(*) FROM oc_rows_hash WHERE ref=?1",
                [&incoming.reference],
                |r| r.get(0),
            )?;
            Ok(if advanced || count != prior_count {
                Diverged::Advanced
            } else {
                Diverged::AtCut
            })
        })
    }
}

fn index(conn: &Connection, reference: &str) -> Result<Option<Index>> {
    Ok(conn
        .query_row(
            "SELECT cut_id,end_offset,format FROM oc_rows_cut WHERE ref=?1",
            [reference],
            |r| {
                Ok(Index {
                    cut_id: r.get(0)?,
                    end_offset: r.get(1)?,
                    format: r.get(2)?,
                })
            },
        )
        .optional()?)
}

fn discard(conn: &Connection, token: &str) -> Result<()> {
    conn.execute("DELETE FROM oc_rows_pending WHERE token=?1", [token])?;
    conn.execute("DELETE FROM oc_rows_prepare WHERE token=?1", [token])?;
    Ok(())
}

#[cfg(test)]
mod tests;
