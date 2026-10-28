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
pub(crate) mod incremental;
pub(crate) mod native;
mod scan;
pub(crate) mod scan_file;
mod short;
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

pub(crate) fn session_directory(config: &Config, native: &str) -> Result<Option<String>> {
    type Entries =
        std::collections::HashMap<(PathBuf, String), (native::FileStamp, Option<String>)>;
    static CLOSED: std::sync::OnceLock<std::sync::Mutex<Entries>> = std::sync::OnceLock::new();
    let stamp = native::ReadGuard::capture(&config.database)?.closed_stamp();
    let cache = CLOSED.get_or_init(Default::default);
    let key = (config.database.clone(), native.to_owned());
    if let Some(stamp) = &stamp {
        if let Some((old, value)) = cache.lock().unwrap().get(&key) {
            if old == stamp {
                return Ok(value.clone());
            }
        }
    }
    let reader = scan::readonly_connection(config)?;
    let value = reader.read(|conn| {
        Ok(conn
            .query_row("SELECT directory FROM session WHERE id=?1", [native], |r| {
                r.get(0)
            })
            .optional()?)
    })?;
    if let Some(stamp) = reader.closed_stamp() {
        let mut cache = cache.lock().unwrap();
        if cache.len() >= 1024 {
            cache.clear();
        }
        cache.insert(key, (stamp, value.clone()));
    }
    Ok(value)
}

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

/// A stopped copy of an OpenCode database, opened read-only by the same rules as every
/// native reader: no live log file is half present, and the file is checked unchanged.
pub(crate) fn readonly_database(path: &std::path::Path) -> Result<native::Reader> {
    scan::readonly_connection(&Config {
        database: path.to_path_buf(),
        server_url: String::new(),
        busy_timeout_ms: busy_timeout(),
    })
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
    pub(crate) digests: crate::spool_digest::Cache,
    observer: std::sync::Mutex<Option<native::Reader>>,
    fast_generation: std::sync::Mutex<std::collections::HashMap<String, incremental::Fence>>,
    pub(crate) reads: incremental::Reads,
    scan: Arc<std::sync::Mutex<scan_file::Phase>>,
}

impl Engine {
    pub(crate) fn scratch(&self, extension: &str) -> PathBuf {
        self.staging_directory
            .join(format!("opencode-{}.{}", uuid::Uuid::new_v4(), extension))
    }
    /// Open the engine, finishing the scan cache's one-time move first if a
    /// start has not finished it yet.
    pub fn open(store: Arc<SqliteStore>, config: Option<Config>) -> Result<Option<Self>> {
        Self::open_with(store, config, false)
    }

    /// Open the engine without waiting for the scan cache's one-time move. The
    /// engine then refuses everything that uses the scan tables until
    /// [`Self::start_scan_move`] has finished the move.
    pub(crate) fn open_deferred(
        store: Arc<SqliteStore>,
        config: Option<Config>,
    ) -> Result<Option<Self>> {
        Self::open_with(store, config, true)
    }

    fn open_with(
        store: Arc<SqliteStore>,
        config: Option<Config>,
        defer: bool,
    ) -> Result<Option<Self>> {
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
        let ready = if defer {
            scan_file::open_ready(&store, &staging_directory)?
        } else {
            scan_file::open(&store, &staging_directory)?;
            true
        };
        let digests = crate::spool_digest::Cache::open(store.clone())?;
        Ok(Some(Self {
            store,
            config,
            staging_directory,
            digests,
            observer: std::sync::Mutex::new(None),
            fast_generation: std::sync::Mutex::new(std::collections::HashMap::new()),
            reads: incremental::Reads::default(),
            scan: Arc::new(std::sync::Mutex::new(if ready {
                scan_file::Phase::Ready
            } else {
                scan_file::Phase::Moving
            })),
        }))
    }

    fn connection<T>(&self, operation: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        self.store
            .with_conn(|connection| Ok(operation(connection)))?
    }

    pub fn lookup(&self, reference: &str) -> Result<Root> {
        self.resolve(&Snapshot::open_short(&self.config)?, reference)?
            .ok_or_else(|| "unknown_ref".into())
    }

    fn resolve(&self, snapshot: &Snapshot, reference: &str) -> Result<Option<Root>> {
        let binding = self.connection(|c| {
            if !c.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='hb_head')",
                [],
                |r| r.get::<_, bool>(0),
            )? {
                return Ok(None);
            }
            Ok(c.query_row(
                "SELECT native,project FROM hb_head WHERE ref=?1 AND harness='opencode'",
                [reference],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )
            .optional()?)
        })?;
        if let Some((id, directory)) = binding {
            let exists: bool = snapshot.conn.read(|conn| {
                Ok(conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM session WHERE id=?1)",
                    [&id],
                    |r| r.get(0),
                )?)
            })?;
            return Ok(exists.then_some(Root { id, directory }));
        }
        snapshot.lookup(reference)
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
        self.prepare_snapshot(reference, path, Snapshot::open(&self.config)?)
    }

    pub(crate) fn prepare_short(&self, reference: &str, path: &Path) -> Result<Prepared> {
        // Refuse before scanning every row of the session and its children:
        // without hashes that describe the committed cut, that scan cannot
        // produce a safe cut anyway.
        self.require_baseline(reference)?;
        self.reconcile_head(reference)?;
        self.prepare_changes(reference, path, true)?
            .ok_or_else(|| "missing_move_segment".into())
    }

    pub(crate) fn change_connection(&self) -> Result<native::Reader> {
        scan::readonly_connection(&self.config)
    }

    pub(crate) fn pause_observer(&self) -> Result<()> {
        self.observer
            .try_lock()
            .map_err(|_| "opencode_read_busy")?
            .take();
        self.fast_generation
            .lock()
            .map_err(|_| "head_backup_observer_poisoned")?
            .clear();
        Ok(())
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn probe_database(&mut self, database: &Path) -> Result<()> {
        *self
            .observer
            .get_mut()
            .map_err(|_| "head_backup_observer_poisoned")? = None;
        self.fast_generation
            .get_mut()
            .map_err(|_| "head_backup_observer_poisoned")?
            .clear();
        self.config.database = database.into();
        Ok(())
    }

    fn prepare_snapshot(
        &self,
        reference: &str,
        path: &Path,
        snapshot: Snapshot,
    ) -> Result<Prepared> {
        let root = self.resolve(&snapshot, reference)?.ok_or("unknown_ref")?;
        // Deletions are found from the previous hashes, so a lost hash index
        // would silently drop tombstones from the cut.
        self.require_baseline(reference)?;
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
    ///
    /// Commits `store.db` first, then the hashes in `scan.db`, then drops the
    /// store's copy of a whole-closure preparation's hashes. A crash after the
    /// first step leaves the cache one cut behind; opening finishes it from the
    /// preparation data each file still holds (see `scan_file`).
    pub fn commit(&self, token: &str) -> Result<()> {
        let reference: String = self.connection(|conn| {
            Ok(conn.query_row(
                "SELECT ref FROM oc_rows_prepare WHERE token=?1",
                [token],
                |r| r.get(0),
            )?)
        })?;
        self.require_baseline(&reference)?;
        self.connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            let base: Option<String> = tx.query_row("SELECT base_cut FROM oc_rows_prepare WHERE token=?1", [token], |r| r.get(0))?;
            if index(&tx, &reference)?.map(|p| p.cut_id) != base { return fail("stale_preparation"); }
            tx.execute("INSERT OR REPLACE INTO oc_rows_cut SELECT ref,cut_id,end_offset,format FROM oc_rows_prepare WHERE token=?1", [token])?;
            tx.execute("DELETE FROM oc_rows_prepare WHERE token=?1", [token])?;
            tx.commit()?;
            Ok(())
        })?;
        scan_file::crash_point("commit_store_committed")?;
        let applied = self.connection(|conn| {
            scan_file::apply_cut(conn, &reference, token)?;
            scan_file::tag(conn, &reference)
        })?;
        scan_file::crash_point("commit_scan_committed")?;
        self.connection(|conn| {
            conn.execute("DELETE FROM oc_rows_pending WHERE token=?1", [token])?;
            Ok(())
        })?;
        if applied.as_deref() != Some(token) {
            return fail("backup_baseline_missing");
        }
        Ok(())
    }

    pub fn abort(&self, token: &str) -> Result<()> {
        self.connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute("DELETE FROM oc_rows_pending WHERE token=?1", [token])?;
            tx.execute("DELETE FROM oc_rows_prepare WHERE token=?1", [token])?;
            tx.commit()?;
            Ok(())
        })?;
        // Leftovers of a crash between the two are dropped when the engine opens.
        scan_file::crash_point("abort_store_committed")?;
        self.connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute("DELETE FROM scan.hb_scan_cut WHERE token=?1", [token])?;
            tx.execute("DELETE FROM scan.hb_scan_delta WHERE token=?1", [token])?;
            tx.commit()?;
            Ok(())
        })
    }

    /// Forget everything this store records about a reference's row stream:
    /// its committed cut, open preparations, and the scan cache's hashes and
    /// observations, as if the stream had never been written here. Head backup
    /// calls this when it adopts a stream recovered from Engram, because rows
    /// this store recorded as sent no longer describe that stream; the next
    /// frame is then a whole-closure checkpoint that starts the row log again.
    pub(crate) fn reset_stream(&self, reference: &str) -> Result<()> {
        self.require_scan()?;
        self.connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                "DELETE FROM main.oc_rows_pending WHERE token IN (SELECT token FROM main.oc_rows_prepare WHERE ref=?1)",
                [reference],
            )?;
            tx.execute("DELETE FROM main.oc_rows_prepare WHERE ref=?1", [reference])?;
            tx.execute("DELETE FROM main.oc_rows_cut WHERE ref=?1", [reference])?;
            tx.commit()?;
            Ok(())
        })?;
        self.connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                "DELETE FROM scan.hb_scan_delta WHERE token IN (SELECT token FROM scan.hb_scan_cut WHERE ref=?1)",
                [reference],
            )?;
            tx.execute("DELETE FROM scan.hb_scan_cut WHERE ref=?1", [reference])?;
            tx.commit()?;
            scan_file::forget(conn, reference)
        })?;
        self.forget_observation(reference)
    }

    pub(crate) fn scan_phase(&self) -> scan_file::Phase {
        self.scan.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// Refuse while the scan cache's one-time move has not finished.
    pub(crate) fn require_scan(&self) -> Result<()> {
        match self.scan_phase() {
            scan_file::Phase::Ready => Ok(()),
            scan_file::Phase::Moving => fail("scan_cache_moving"),
            scan_file::Phase::Failed(reason) => fail(&format!("scan_cache_unavailable: {reason}")),
        }
    }

    /// Finish the scan cache's one-time move on a thread of its own, if this
    /// engine was opened before it finished. `report` receives `None` once the
    /// cache is ready, or the reason it is not.
    pub(crate) fn start_scan_move(
        &self,
        report: impl Fn(Option<String>) + Send + 'static,
    ) -> Result<Option<std::thread::JoinHandle<()>>> {
        if self.scan_phase() != scan_file::Phase::Moving {
            return Ok(None);
        }
        report(Some("scan_cache_moving".into()));
        let store = self.store.clone();
        let directory = self.staging_directory.clone();
        let phase = self.scan.clone();
        // A test's simulated crash armed on the calling thread fires in the move.
        #[cfg(test)]
        let armed = scan_file::take_crash_point();
        let thread = std::thread::Builder::new()
            .name("scan-cache-move".into())
            .spawn(move || {
                #[cfg(test)]
                if let Some(point) = armed {
                    scan_file::crash_at(point);
                }
                let next = match scan_file::finish(&store, &directory) {
                    Ok(()) => scan_file::Phase::Ready,
                    Err(error) => {
                        tracing::warn!(target: "head_backup", reason = "scan_cache_move_failed", error = %error, "scan cache move failed; head backup and moves stay held until the next start resumes it");
                        scan_file::Phase::Failed(error.to_string())
                    }
                };
                let reason = match &next {
                    scan_file::Phase::Failed(reason) => {
                        Some(format!("scan_cache_unavailable: {reason}"))
                    }
                    _ => None,
                };
                *phase.lock().unwrap_or_else(|p| p.into_inner()) = next;
                report(reason);
            })?;
        Ok(Some(thread))
    }

    /// Refuse with `backup_baseline_missing` unless this reference's hashes in
    /// `scan.db` describe the store's committed cut.
    pub(crate) fn require_baseline(&self, reference: &str) -> Result<()> {
        self.require_scan()?;
        if self.connection(|c| scan_file::baseline(c, reference))? {
            self.forget_observation(reference)?;
        }
        Ok(())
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

#[cfg(test)]
mod tests;
