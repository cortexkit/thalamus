//! Head backup's scan cache lives in its own SQLite file, `scan.db`, beside the
//! module store. Engram copies `store.db` whole every night. Kept inside it, the
//! scan cache was most of that file's size and its writes touched pages all
//! over it; kept apart, it leaves the nightly copy small. The catalog declares
//! `scan.db` excluded.
//!
//! The file is attached to the store's single writer connection as the schema
//! `scan`, so unqualified table names keep resolving. No transaction spans both
//! files. Committing a cut writes `store.db` first and `scan.db` second, so a
//! crash between the two leaves the cache's hashes behind the store, never
//! ahead of it. (Preparing an incremental cut does the reverse: it saves the
//! cut's delta in `scan.db` before the store records the preparation, so a
//! commit always finds it; a delta whose preparation never reached the store is
//! dropped on open.)
//!
//! * The row log's records are keyed replacements: a row record carries its
//!   table and key and replaces whatever the fold held for that key, and a
//!   tombstone removes it (`codec.rs` `Record`, folded with `INSERT OR REPLACE`
//!   and `DELETE` in `staging.rs`). Sending a row whose bytes are already in the
//!   stream again changes nothing in the fold.
//! * Only `scan.db` decides that a change is backed up: a row stops being dirty,
//!   and its hash enters `oc_rows_hash`, in the same `scan.db` transaction. That
//!   transaction runs after the store committed the cut, and the cut is committed
//!   only after the cut's bytes were written to the stream spool. So a change is
//!   never marked backed up before its bytes are in the stream.
//! * What a commit applies stays until it is applied: an incremental cut's
//!   delta in `scan.db`, a whole-closure cut's hash list in the store's
//!   `oc_rows_pending`. A restart finishes a commit the crash interrupted
//!   instead of re-sending it.
//!
//! The hash index is trusted only while `oc_rows_hash_cut` names the same cut as
//! the store's `oc_rows_cut`. Otherwise the stream has records this file cannot
//! account for (a discarded or replaced `scan.db`, a store rewound by a restore),
//! and both backup and moves refuse with `backup_baseline_missing` rather than
//! resend everything or miss a deletion.
//!
//! `scan.db` belongs to one store: it records the store's marker and the
//! generation of the store's latest high-water scrub. A file recorded for another
//! store, written before the latest scrub, missing, or unreadable is discarded and
//! replaced by an empty one.
//!
//! The first start of a build that has this file moves the tables out of
//! `store.db` once (copy, verify, rename, drop, `VACUUM`), which takes tens of
//! seconds on a large store. The module runs it on its own thread after it
//! starts serving; until it finishes, head backup passes do nothing, agent-data
//! operations other than status are refused as busy, and health names the move.
//! A restart part-way through resumes from the last recorded step.

use super::{fail, index, Result};
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, Connection, OptionalExtension};
use std::path::{Path, PathBuf};

pub(crate) const FILE_NAME: &str = "scan.db";
const BUILDING: &str = "scan.db.building";
/// Recorded in the file; a file in another layout is discarded, never read.
const FORMAT: &str = "1";
const SCHEMA_SQL: &str = include_str!("scan_schema.sql");
const INDEX_SQL: &str = include_str!("scan_indexes.sql");

/// The tables that left `store.db`. Each is a cache of what head backup has
/// observed or already sent; `oc_rows_cut`, `oc_rows_prepare` and
/// `oc_rows_pending` record the stream itself and its preparations and stay.
pub(crate) const MOVED: [&str; 7] = [
    "hb_scan_state",
    "hb_scan_owner",
    "hb_scan_row",
    "hb_scan_dirty",
    "hb_scan_delta",
    "hb_scan_cut",
    "oc_rows_hash",
];
const TABLES: [&str; 9] = [
    "scan_meta",
    "hb_scan_state",
    "hb_scan_owner",
    "hb_scan_row",
    "hb_scan_dirty",
    "hb_scan_delta",
    "hb_scan_cut",
    "oc_rows_hash",
    "oc_rows_hash_cut",
];

pub(crate) const NAMESPACE: &str = "harness_head_backup_scan_file";
/// Version 1 records that the tables were copied into `scan.db` and verified,
/// and drops them from `store.db` in the same transaction. Version 2 records the
/// one `VACUUM` that returns their pages to the file system. A new namespace,
/// not a new version of `harness_head_backup_scan`, so an older build that
/// knows nothing of it still opens the store (its scan queries then fail with
/// a missing table; it never rebuilds an empty cache and resends every row).
pub(crate) const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        statements: "DROP TABLE IF EXISTS hb_scan_state;
DROP TABLE IF EXISTS hb_scan_owner;
DROP TABLE IF EXISTS hb_scan_row;
DROP TABLE IF EXISTS hb_scan_dirty;
DROP TABLE IF EXISTS hb_scan_delta;
DROP TABLE IF EXISTS hb_scan_cut;
DROP TABLE IF EXISTS oc_rows_hash;
CREATE TABLE hb_scan_vacuum(pending INTEGER NOT NULL);",
    },
    Migration {
        version: 2,
        statements: "DROP TABLE hb_scan_vacuum;",
    },
];

#[cfg(test)]
thread_local! {
    static CRASH_AT: std::cell::RefCell<Option<&'static str>> = const { std::cell::RefCell::new(None) };
}

/// Make the next pass through `point` on this thread fail as if the process died
/// there: every earlier commit is kept and nothing after it runs.
#[cfg(test)]
pub(crate) fn crash_at(point: &'static str) {
    CRASH_AT.with(|slot| *slot.borrow_mut() = Some(point));
}

#[cfg(test)]
pub(super) fn take_crash_point() -> Option<&'static str> {
    CRASH_AT.with(|slot| slot.borrow_mut().take())
}

pub(super) fn crash_point(point: &'static str) -> Result<()> {
    #[cfg(test)]
    if CRASH_AT.with(|slot| *slot.borrow() == Some(point)) {
        CRASH_AT.with(|slot| slot.borrow_mut().take());
        return fail(&format!("simulated crash at {point}"));
    }
    let _ = point;
    Ok(())
}

/// Where the scan file stands for one engine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    /// Attached; the scan tables may be used.
    Ready,
    /// The one-time move has not finished; nothing may use the scan tables.
    Moving,
    /// The move failed in this process. The next start resumes it.
    Failed(String),
}

fn with<T>(store: &SqliteStore, operation: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    store.with_conn(|connection| Ok(operation(connection)))?
}

fn exists(c: &Connection, schema: &str, table: &str) -> rusqlite::Result<bool> {
    c.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM {schema}.sqlite_master WHERE type='table' AND name=?1)"
        ),
        [table],
        |r| r.get(0),
    )
}

fn attached(c: &Connection) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_database_list WHERE name='scan')",
        [],
        |r| r.get(0),
    )
}

/// The value `scan.db` must carry to belong to this store: the store's own
/// random marker, then the generation of its latest high-water scrub. A scrub
/// means the store was rewound (usually restored), so a cache built before it
/// may describe cuts the store no longer has.
fn identity(c: &Connection) -> rusqlite::Result<String> {
    c.execute_batch("CREATE TABLE IF NOT EXISTS main.hb_scan_file_marker(id TEXT NOT NULL);")?;
    c.execute(
        "INSERT INTO main.hb_scan_file_marker SELECT lower(hex(randomblob(16))) WHERE NOT EXISTS(SELECT 1 FROM main.hb_scan_file_marker)",
        [],
    )?;
    let marker: String =
        c.query_row("SELECT id FROM main.hb_scan_file_marker", [], |r| r.get(0))?;
    let scrub: i64 = if exists(c, "main", "high_water_scrub")? {
        c.query_row(
            "SELECT COALESCE(MAX(generation),0) FROM main.high_water_scrub",
            [],
            |r| r.get(0),
        )?
    } else {
        0
    };
    Ok(format!("{marker}:{scrub}"))
}

fn companions(path: &Path) -> [PathBuf; 4] {
    let name = path.as_os_str().to_owned();
    let with = |suffix: &str| {
        let mut name = name.clone();
        name.push(suffix);
        PathBuf::from(name)
    };
    [
        path.to_owned(),
        with("-wal"),
        with("-shm"),
        with("-journal"),
    ]
}

/// Remove a database file and its journals. A leftover `-wal` must go before a
/// new file takes the name: SQLite would replay it into the new file.
fn remove_database(path: &Path) -> Result<()> {
    for file in companions(path) {
        match std::fs::remove_file(&file) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
            _ => {}
        }
    }
    Ok(())
}

fn sync_directory(path: &Path) -> Result<()> {
    std::fs::File::open(path.parent().ok_or("scan file directory missing")?)?.sync_all()?;
    Ok(())
}

/// A new empty scan file: owner-only from its first byte, like the store.
fn create(path: &Path, identity: &str, indexes: bool) -> Result<()> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    drop(options.open(path)?);
    let conn = Connection::open(path)?;
    conn.execute_batch(SCHEMA_SQL)?;
    if indexes {
        conn.execute_batch(INDEX_SQL)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
    }
    conn.execute(
        "INSERT INTO scan_meta VALUES ('format',?1),('store',?2)",
        params![FORMAT, identity],
    )?;
    drop(conn);
    std::fs::File::open(path)?.sync_all()?;
    sync_directory(path)
}

/// Attach, migrate on first start, discard a file that does not belong, and
/// finish commits a crash interrupted, all before returning.
pub(super) fn open(store: &SqliteStore, directory: &Path) -> Result<()> {
    if !open_ready(store, directory)? {
        finish(store, directory)?;
    }
    Ok(())
}

/// Attach the scan file when the one-time move is already recorded, and report
/// whether it was. When it was not, nothing is attached and [`finish`] must run
/// before anything reads the scan tables; until then they are still in
/// `store.db`, so the caller holds every user of them.
pub(super) fn open_ready(store: &SqliteStore, directory: &Path) -> Result<bool> {
    with(store, |c| {
        if attached(c)? {
            c.execute_batch("DETACH DATABASE scan")?;
        }
        Ok(())
    })?;
    match recorded(store)? {
        0 | 1 => Ok(false),
        2 => {
            attach(store, &directory.join(FILE_NAME))?;
            with(store, recover)?;
            Ok(true)
        }
        _ => fail("head_backup_scan_file_schema_ahead"),
    }
}

fn recorded(store: &SqliteStore) -> Result<u32> {
    with(store, |c| {
        Ok(c.query_row(
            "SELECT COALESCE(MAX(version),0) FROM cortexkit_schema_version WHERE namespace=?1",
            [NAMESPACE],
            |r| r.get(0),
        )?)
    })
}

/// Run whatever part of the one-time move is not yet recorded, then attach.
/// Each step resumes from the last recorded one, so a restart part-way through
/// continues the move instead of starting it over.
pub(super) fn finish(store: &SqliteStore, directory: &Path) -> Result<()> {
    let recorded = recorded(store)?;
    if recorded > 2 {
        return fail("head_backup_scan_file_schema_ahead");
    }
    if recorded < 1 {
        move_tables(store, directory)?;
    }
    if recorded < 2 {
        compact(store)?;
    }
    attach(store, &directory.join(FILE_NAME))?;
    with(store, recover)
}

/// The one-time copy of the scan tables out of `store.db`.
///
/// The copy is built under a temporary name and verified by row count, then
/// renamed into place, and only then does one store transaction drop the
/// originals and record the migration. A crash before that transaction leaves
/// the originals untouched and the next start rebuilds the copy from scratch,
/// so no row is lost or copied twice. After it, the originals are gone and the
/// placed copy is the only one.
fn move_tables(store: &SqliteStore, directory: &Path) -> Result<()> {
    let started = std::time::Instant::now();
    let target = directory.join(FILE_NAME);
    let building = directory.join(BUILDING);
    remove_database(&building)?;
    let identity = with(store, |c| Ok(identity(c)?))?;
    create(&building, &identity, false)?;
    // The copy reads `store.db` through a connection of its own, so the store's
    // writer stays free for everything else the module does meanwhile. Nothing
    // writes the scan tables during the copy: their users are held until the
    // move finishes, and the snapshot the copy reads is one transaction.
    let store_path: String = with(store, |c| {
        Ok(c.query_row(
            "SELECT file FROM pragma_database_list WHERE name='main'",
            [],
            |r| r.get(0),
        )?)
    })?;
    let reader = Connection::open_with_flags(
        &store_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    reader.busy_timeout(std::time::Duration::from_secs(5))?;
    reader.execute(
        "ATTACH DATABASE ?1 AS scan_build",
        [building.to_str().ok_or("non-UTF-8 scan file path")?],
    )?;
    let copied = copy_into_build(&reader);
    drop(reader);
    let copied = copied?;
    crash_point("scan_move_copied")?;
    let conn = Connection::open(&building)?;
    conn.execute_batch(INDEX_SQL)?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    drop(conn);
    std::fs::File::open(&building)?.sync_all()?;
    for stale in &companions(&target)[1..] {
        match std::fs::remove_file(stale) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
            _ => {}
        }
    }
    std::fs::rename(&building, &target)?;
    sync_directory(&target)?;
    crash_point("scan_move_placed")?;
    if store.migrate(NAMESPACE, &MIGRATIONS[..1])?.store_ahead() {
        return fail("head_backup_scan_file_schema_ahead");
    }
    tracing::info!(target: "head_backup", rows = copied, elapsed_ms = started.elapsed().as_millis() as u64, "scan cache moved out of the module store");
    crash_point("scan_move_dropped")?;
    Ok(())
}

/// Copy every scan table present in `main` into the attached `scan_build`, in
/// one transaction, and check that each holds exactly the source's rows.
fn copy_into_build(c: &Connection) -> Result<u64> {
    // The copy is large and written once; a bigger page cache keeps the primary
    // key indexes from thrashing. It applies to the build file only.
    c.execute_batch("PRAGMA scan_build.cache_size=-262144;")?;
    let tx = c.unchecked_transaction()?;
    let mut expected = Vec::new();
    for table in MOVED {
        if !exists(&tx, "main", table)? {
            continue;
        }
        if table == "hb_scan_cut" {
            // The older layout held only the token. A preparation without its
            // store row can never commit, so only prepared tokens are kept, with
            // the reference and base cut a restart needs to finish a commit.
            let source = "FROM main.hb_scan_cut c JOIN main.oc_rows_prepare p ON p.token=c.token";
            tx.execute(
                &format!("INSERT INTO scan_build.hb_scan_cut(token,ref,base_cut) SELECT c.token,p.ref,p.base_cut {source}"),
                [],
            )?;
            expected.push((
                table,
                tx.query_row(&format!("SELECT COUNT(*) {source}"), [], |r| {
                    r.get::<_, i64>(0)
                })?,
            ));
        } else {
            tx.execute(
                &format!("INSERT INTO scan_build.{table} SELECT * FROM main.{table}"),
                [],
            )?;
            expected.push((
                table,
                tx.query_row(&format!("SELECT COUNT(*) FROM main.{table}"), [], |r| {
                    r.get::<_, i64>(0)
                })?,
            ));
        }
    }
    // The store committed every hash together with its cut, so each reference's
    // hashes describe exactly the store's current cut.
    tx.execute(
        "INSERT INTO scan_build.oc_rows_hash_cut SELECT ref,cut_id FROM main.oc_rows_cut",
        [],
    )?;
    tx.commit()?;
    let mut total = 0u64;
    for (table, count) in expected {
        let copied: i64 = c.query_row(
            &format!("SELECT COUNT(*) FROM scan_build.{table}"),
            [],
            |r| r.get(0),
        )?;
        if copied != count {
            return fail(&format!(
                "head_backup_scan_move_count_mismatch: {table} {copied} of {count}"
            ));
        }
        total += u64::try_from(count)?;
    }
    Ok(total)
}

/// Return the dropped tables' pages to the file system once. Without it the
/// store keeps its size as free pages and the nightly copy does not shrink.
fn compact(store: &SqliteStore) -> Result<()> {
    let started = std::time::Instant::now();
    with(store, |c| {
        c.execute_batch("VACUUM main;")?;
        c.query_row("PRAGMA main.wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?;
        Ok(())
    })?;
    crash_point("scan_move_compacted")?;
    if store.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return fail("head_backup_scan_file_schema_ahead");
    }
    tracing::info!(target: "head_backup", elapsed_ms = started.elapsed().as_millis() as u64, "module store compacted after the scan cache moved");
    Ok(())
}

/// Attach `scan.db`, or discard it and attach an empty one when it is missing,
/// unreadable or not this store's.
fn attach(store: &SqliteStore, path: &Path) -> Result<()> {
    with(store, |c| {
        if attached(c)? {
            c.execute_batch("DETACH DATABASE scan")?;
        }
        Ok(())
    })?;
    let identity = with(store, |c| Ok(identity(c)?))?;
    let reason = match with(store, |c| Ok(try_attach(c, path, &identity)))? {
        Ok(()) => return Ok(()),
        Err(reason) => reason,
    };
    tracing::warn!(target: "head_backup", reason = %reason, "scan cache discarded; streams with a committed cut refuse with backup_baseline_missing");
    remove_database(path)?;
    create(path, &identity, true)?;
    with(store, |c| Ok(try_attach(c, path, &identity)))?
        .map_err(|reason| format!("head_backup_scan_file_unusable: {reason}").into())
}

fn try_attach(c: &Connection, path: &Path, identity: &str) -> std::result::Result<(), String> {
    if !path.exists() {
        return Err("scan_file_missing".into());
    }
    let path = path.to_str().ok_or("non-UTF-8 scan file path")?;
    c.execute("ATTACH DATABASE ?1 AS scan", [path])
        .map_err(|e| format!("scan_file_unreadable: {e}"))?;
    let checked = (|| -> std::result::Result<(), String> {
        let tables: i64 = c
            .query_row(
                &format!(
                    "SELECT COUNT(*) FROM scan.sqlite_master WHERE type='table' AND name IN ({})",
                    TABLES.map(|t| format!("'{t}'")).join(",")
                ),
                [],
                |r| r.get(0),
            )
            .map_err(|e| format!("scan_file_unreadable: {e}"))?;
        if tables != TABLES.len() as i64 {
            return Err("scan_file_unreadable: tables missing".into());
        }
        let meta = |key: &str| -> std::result::Result<Option<String>, String> {
            c.query_row(
                "SELECT value FROM scan.scan_meta WHERE key=?1",
                [key],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| format!("scan_file_unreadable: {e}"))
        };
        if meta("format")?.as_deref() != Some(FORMAT) {
            return Err("scan_file_format".into());
        }
        if meta("store")?.as_deref() != Some(identity) {
            return Err("scan_file_foreign".into());
        }
        // Hashes are committed after the store's cut and trusted only while they
        // name the store's cut, so the cache needs no stronger durability than
        // the store has.
        let synchronous: i64 = c
            .query_row("PRAGMA main.synchronous", [], |r| r.get(0))
            .map_err(|e| e.to_string())?;
        c.execute_batch(&format!("PRAGMA scan.synchronous={synchronous};"))
            .map_err(|e| e.to_string())?;
        Ok(())
    })();
    if checked.is_err() {
        let _ = c.execute_batch("DETACH DATABASE scan");
    }
    checked
}

/// Finish what a crash interrupted: apply each committed cut `scan.db` has not
/// applied yet, forget references the store no longer has a cut for, and drop
/// preparation leftovers no store preparation refers to.
fn recover(c: &Connection) -> Result<()> {
    let cuts: Vec<(String, String)> = {
        let mut q = c.prepare("SELECT ref,cut_id FROM main.oc_rows_cut")?;
        let rows = q.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        rows.collect::<rusqlite::Result<_>>()?
    };
    for (reference, cut) in cuts {
        if tag(c, &reference)?.as_deref() != Some(cut.as_str()) {
            apply_cut(c, &reference, &cut)?;
        }
    }
    let stale: Vec<String> = {
        let mut q = c.prepare("SELECT ref FROM scan.oc_rows_hash_cut WHERE ref NOT IN (SELECT ref FROM main.oc_rows_cut)")?;
        let rows = q.query_map([], |r| r.get(0))?;
        rows.collect::<rusqlite::Result<_>>()?
    };
    for reference in stale {
        forget(c, &reference)?;
    }
    let tx = c.unchecked_transaction()?;
    tx.execute("DELETE FROM scan.hb_scan_delta WHERE token NOT IN (SELECT token FROM main.oc_rows_prepare)", [])?;
    tx.execute(
        "DELETE FROM scan.hb_scan_cut WHERE token NOT IN (SELECT token FROM main.oc_rows_prepare)",
        [],
    )?;
    tx.commit()?;
    c.execute(
        "DELETE FROM main.oc_rows_pending WHERE token NOT IN (SELECT token FROM main.oc_rows_prepare)",
        [],
    )?;
    Ok(())
}

/// The cut a reference's hashes describe.
pub(super) fn tag(c: &Connection, reference: &str) -> Result<Option<String>> {
    Ok(c.query_row(
        "SELECT cut_id FROM scan.oc_rows_hash_cut WHERE ref=?1",
        [reference],
        |r| r.get(0),
    )
    .optional()?)
}

/// Bring a reference's hashes to the store's committed `cut` if this file still
/// holds that cut's changes: the delta of an incremental cut prepared on top of
/// the hashes it has, or the full hash list of a whole-closure cut, which the
/// store keeps until the hashes are applied. Otherwise nothing changes and the
/// reference stays without a baseline.
pub(super) fn apply_cut(c: &Connection, reference: &str, cut: &str) -> Result<()> {
    let tx = c.unchecked_transaction()?;
    let incremental: Option<Option<String>> = tx
        .query_row(
            "SELECT base_cut FROM scan.hb_scan_cut WHERE token=?1 AND ref=?2",
            params![cut, reference],
            |r| r.get(0),
        )
        .optional()?;
    let current = tag(&tx, reference)?;
    if let Some(base) = incremental {
        // A cut with no base is a stream's first frame or a head-backup
        // checkpoint's first frame: it starts the row log again, so the rows
        // it wrote replace every hash the reference had.
        if base.is_some() && current != base {
            return Ok(());
        }
        if base.is_none() {
            tx.execute("DELETE FROM scan.oc_rows_hash WHERE ref=?1", [reference])?;
        }
        tx.execute("DELETE FROM scan.oc_rows_hash WHERE ref=?1 AND (table_name,row_key) IN (SELECT table_name,row_key FROM scan.hb_scan_delta WHERE token=?2)",params![reference,cut])?;
        tx.execute("INSERT INTO scan.oc_rows_hash SELECT ?1,table_name,row_key,hash FROM scan.hb_scan_delta WHERE token=?2 AND hash IS NOT NULL",params![reference,cut])?;
        tx.execute("DELETE FROM scan.hb_scan_row WHERE ref=?1 AND (table_name,row_key) IN (SELECT table_name,row_key FROM scan.hb_scan_delta WHERE token=?2 AND hash IS NULL)",params![reference,cut])?;
        tx.execute("DELETE FROM scan.hb_scan_dirty WHERE ref=?1 AND (table_name,row_key) IN (SELECT table_name,row_key FROM scan.hb_scan_delta WHERE token=?2)",params![reference,cut])?;
        tx.execute("DELETE FROM scan.hb_scan_delta WHERE token=?1", [cut])?;
        tx.execute("DELETE FROM scan.hb_scan_cut WHERE token=?1", [cut])?;
    } else {
        // A whole-closure preparation always lists at least the root session, so
        // an empty list means the hashes are not here to apply.
        let full: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM main.oc_rows_pending WHERE token=?1)",
            [cut],
            |r| r.get(0),
        )?;
        if !full {
            return Ok(());
        }
        tx.execute("DELETE FROM scan.oc_rows_hash WHERE ref=?1", [reference])?;
        tx.execute("INSERT INTO scan.oc_rows_hash SELECT ?1,table_name,row_key,hash FROM main.oc_rows_pending WHERE token=?2", params![reference, cut])?;
    }
    tx.execute(
        "INSERT OR REPLACE INTO scan.oc_rows_hash_cut VALUES (?1,?2)",
        params![reference, cut],
    )?;
    tx.commit()?;
    Ok(())
}

/// Record that a reference's hashes now describe `cut`, after a receiver wrote
/// them from a staged fold in the same transaction.
pub(super) fn set_tag(c: &Connection, reference: &str, cut: &str) -> Result<()> {
    c.execute(
        "INSERT OR REPLACE INTO scan.oc_rows_hash_cut VALUES (?1,?2)",
        params![reference, cut],
    )?;
    Ok(())
}

/// The `hb_scan_state` keys that belong to one reference.
pub(crate) fn state_keys(reference: &str) -> Vec<String> {
    let mut keys: Vec<String> = [
        "initialized",
        "closed_seen",
        "highwater",
        "last_poll",
        "reconcile_needed",
        "observation",
    ]
    .iter()
    .map(|prefix| format!("{prefix}:{reference}"))
    .collect();
    for table in ["session", "message", "part"] {
        keys.push(format!("tail:{reference}:{table}"));
    }
    keys
}

/// Drop everything the cache knows about a reference whose stream the store no
/// longer has, so a new stream starts by observing and sending every row.
pub(super) fn forget(c: &Connection, reference: &str) -> Result<()> {
    let tx = c.unchecked_transaction()?;
    for table in [
        "hb_scan_row",
        "hb_scan_dirty",
        "hb_scan_owner",
        "oc_rows_hash",
        "oc_rows_hash_cut",
    ] {
        tx.execute(
            &format!("DELETE FROM scan.{table} WHERE ref=?1"),
            [reference],
        )?;
    }
    for key in state_keys(reference) {
        tx.execute("DELETE FROM scan.hb_scan_state WHERE key=?1", [key])?;
    }
    tx.execute(
        "DELETE FROM scan.hb_scan_state WHERE key='census' AND json_extract(data,'$.reference')=?1",
        [reference],
    )?;
    tx.commit()?;
    Ok(())
}

/// Whether a reference's hashes may be used, finishing an interrupted commit
/// first. `Ok(true)` when the cache had to forget a reference whose stream the
/// store no longer has; the caller then drops its in-memory observation too.
pub(super) fn baseline(c: &Connection, reference: &str) -> Result<bool> {
    let cut = index(c, reference)?.map(|i| i.cut_id);
    let current = tag(c, reference)?;
    let Some(cut) = cut else {
        if current.is_some() {
            forget(c, reference)?;
            return Ok(true);
        }
        // No cut means an empty stream: no hash may claim a row is already in it.
        c.execute("DELETE FROM scan.oc_rows_hash WHERE ref=?1", [reference])?;
        return Ok(false);
    };
    if current.as_deref() != Some(cut.as_str()) {
        apply_cut(c, reference, &cut)?;
        if tag(c, reference)?.as_deref() != Some(cut.as_str()) {
            return fail("backup_baseline_missing");
        }
    }
    Ok(false)
}

/// The scan tables a migration of `harness_head_backup_scan` creates in the
/// store when it first runs after the move (a new store, or head backup newly
/// enabled). They are empty and would hide the attached tables of the same
/// name, so they are dropped. A non-empty one is refused, never dropped.
pub(super) fn drop_shadowing(c: &Connection) -> Result<()> {
    // Before the move finishes, the store's tables are the only copy; the move
    // itself copies and drops them.
    if !attached(c)? {
        return Ok(());
    }
    for table in MOVED {
        if !exists(c, "main", table)? {
            continue;
        }
        let rows: i64 = c.query_row(&format!("SELECT COUNT(*) FROM main.{table}"), [], |r| {
            r.get(0)
        })?;
        if rows > 0 {
            return fail(&format!("head_backup_scan_table_in_store: {table}"));
        }
        c.execute_batch(&format!("DROP TABLE main.{table};"))?;
    }
    Ok(())
}

/// Store tables the one `VACUUM` gives fresh rowids: those with neither an
/// INTEGER PRIMARY KEY nor any index (SQLite copies every other table's rows
/// with their rowids, and every table in rowid order). Neither one's rowid is
/// read anywhere: `harness_agent_swap` is a one-row flag read by value and
/// `hb_scan_file_marker` a one-row marker. The tables the module reads with
/// `ORDER BY rowid` all have an index, so they keep their rowids.
#[cfg(test)]
pub(crate) const RENUMBERED_BY_VACUUM: &[&str] = &["harness_agent_swap", "hb_scan_file_marker"];
