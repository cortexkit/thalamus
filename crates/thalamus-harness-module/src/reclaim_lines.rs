//! `ck-thalamus-harness reclaim-lines`: delete the dead history lines of every live
//! session in this module's store, offline, then compact the file.
//!
//! A session's stored history is keyed by a line, and the session record names its one
//! current line. The lines a session left are dead; the running module deletes them a few
//! writes at a time ([`crate::runner::store::dead_lines`]). A store written by builds that
//! never deleted them can hold millions of such rows, which this command deletes in one
//! offline run with the same deletes, then gives the freed pages back to the file system
//! with `VACUUM` and checks the file with `PRAGMA integrity_check`.
//!
//! It also forgets, once for every live session, the numbers the lifetime message index
//! kept for messages the session's history no longer holds
//! ([`crate::runner::store::lifetime_numbers`]), after deleting that session's dead lines.
//!
//! The module must be stopped: the store is opened under its writer lease, and a store
//! whose lease a running module holds is refused by name (`module_running`). `VACUUM`
//! writes a second copy of the file's content, so the command refuses by name
//! (`not_enough_space`) when the store's folder hasn't room for one more copy of the file
//! and its `-wal`. `--dry-run` opens the file read-only and only counts, so it changes no
//! byte of the store (SQLite leaves an empty `-wal` and a `-shm` index beside a store
//! that had none, as for any reader) and can run on a copy of the live store.
use crate::runner::store::{
    dead_lines::{self, LineDelete, Step},
    lifetime_numbers, Tx,
};
use crate::StoreAssembly;
use rusqlite::{Connection, OpenFlags};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

pub const SUBCOMMAND: &str = "reclaim-lines";

const USAGE: &str = "reclaim-lines --data <module data folder> [--dry-run]";

/// The store's file in the module's data folder.
const STORE_FILE: &str = "store.db";

/// What the command was asked to do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Args {
    /// The module's data folder, which holds `store.db`.
    pub data: PathBuf,
    /// Count what would be deleted, and write nothing.
    pub dry_run: bool,
}

pub(crate) fn parse(args: Vec<OsString>) -> Result<Args, String> {
    let mut args = args.into_iter();
    let mut data = None;
    let mut dry_run = false;
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--data") if data.is_none() => {
                let value = args
                    .next()
                    .filter(|v| !v.is_empty() && !v.to_string_lossy().starts_with("--"))
                    .ok_or("--data requires a value")?;
                data = Some(PathBuf::from(value));
            }
            Some("--dry-run") if !dry_run => dry_run = true,
            _ => {
                return Err(format!(
                    "unknown argument: {}: {USAGE}",
                    arg.to_string_lossy()
                ))
            }
        }
    }
    Ok(Args {
        data: data.ok_or(format!("--data <module data folder> is required: {USAGE}"))?,
        dry_run,
    })
}

/// Run the subcommand; answers the process exit code.
pub fn run(args: Vec<OsString>) -> i32 {
    use cortexkit_cli_output::{errln, outln};

    if crate::cli::contains_help(&args) {
        if let Some(usage) = crate::cli::command_usage(SUBCOMMAND) {
            outln!("{usage}");
            return 0;
        }
    }
    let args = match parse(args) {
        Ok(args) => args,
        Err(error) => {
            errln!("{SUBCOMMAND}: {error}");
            if !error.contains("Try '") {
                errln!("{}", crate::cli::try_help(SUBCOMMAND));
            }
            return 2;
        }
    };
    let mut out = std::io::stdout().lock();
    match reclaim(
        &args,
        &thalamus_harness::background::available_bytes,
        &mut out,
    ) {
        Ok(_) => 0,
        Err(error) => {
            let _ = out.flush();
            errln!("{SUBCOMMAND}: {error}");
            1
        }
    }
}

/// What one session had removed or, in a dry run, has to remove: its dead lines with
/// their rows, and the numbers the lifetime index kept for messages the session's
/// history no longer holds ([`crate::runner::store::lifetime_numbers`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Session {
    pub session: String,
    pub lines: u64,
    pub rows: u64,
    pub numbers: u64,
}

/// What a run did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Report {
    /// Each session with anything to remove, by session.
    pub sessions: Vec<Session>,
    /// The bytes of `store.db` and its `-wal` before the run, and after its compaction.
    pub size_before: u64,
    pub size_after: Option<u64>,
    /// What `PRAGMA integrity_check` answered after the compaction.
    pub integrity: Option<String>,
}

/// Delete (or with `args.dry_run` count) every dead line of every live session in the
/// store of `args.data` and the session's stale message numbers, then compact and check
/// the file. `available` answers the bytes free on the volume of a folder. Progress is
/// printed to `out` as it goes.
pub(crate) fn reclaim(
    args: &Args,
    available: &dyn Fn(&Path) -> std::io::Result<u64>,
    out: &mut dyn Write,
) -> Result<Report, crate::Error> {
    let path = args.data.join(STORE_FILE);
    if !path.is_file() {
        return Err(format!("{} isn't a store file", path.display()).into());
    }
    let namespace = recorded_namespace(&path)?;
    let size_before = size(&path);
    writeln!(out, "store: {} ({size_before} bytes)", path.display())?;
    if args.dry_run {
        let conn = open_read_only(&path)?;
        let started = Instant::now();
        let sessions = count(&conn)?;
        print(out, &sessions, started.elapsed(), true)?;
        writeln!(out, "dry run: nothing was written")?;
        return Ok(Report {
            sessions,
            size_before,
            size_after: None,
            integrity: None,
        });
    }
    // Refused before anything is written, then again before the compaction, which
    // meets a `-wal` the deletes made larger.
    room_for_a_copy(&path, available)?;
    let db = open_leased(&path, namespace)?;
    let store = crate::runner::store::Store::open(db.clone())?;
    let started = Instant::now();
    let dead = db.with_read(|conn| dead_lines::dead_lines(conn, None))?;
    let live = db.with_read(lifetime_numbers::live_sessions)?;
    let mut sessions: BTreeMap<String, Session> = BTreeMap::new();
    // How many writes the deletes made and the longest any took. The running module
    // makes the same writes when it deletes a dead line, so a rehearsal on a copy of a
    // store shows how long one such write would hold that store's writer.
    let (mut writes, mut longest_write) = (0u64, Duration::ZERO);
    for (session, lineage) in dead {
        let mut delete = LineDelete::new(&session, &lineage);
        let rows = loop {
            match delete.step(&store, dead_lines::BATCH)? {
                Step::More(_) => continue,
                Step::Done(rows) => break Some(rows),
                // The module is stopped, so nothing moves a session meanwhile; a line
                // that is no longer dead is left as it is.
                Step::Stopped => break None,
            }
        };
        writes += delete.writes;
        longest_write = longest_write.max(delete.longest_write);
        if let Some(rows) = rows {
            let found = found(&mut sessions, &session);
            found.lines += 1;
            found.rows += rows;
        }
    }
    // Once a session's dead lines are gone, its stale numbers go, a batch per write.
    for (session, lineage) in live {
        let mut numbers = 0;
        loop {
            let forgotten = store.write(&session, |tx| match tx.live_line()? {
                Some(current) if current == lineage => {
                    tx.forget_some_numbers_off_line(&lineage, dead_lines::BATCH as u64)
                }
                _ => Ok(0),
            })?;
            numbers += forgotten;
            if forgotten < dead_lines::BATCH as u64 {
                break;
            }
        }
        if numbers > 0 {
            found(&mut sessions, &session).numbers = numbers;
        }
    }
    let sessions: Vec<Session> = sessions.into_values().collect();
    print(out, &sessions, started.elapsed(), false)?;
    writeln!(
        out,
        "line deletes: {writes} writes of at most {} rows, the longest {} ms",
        dead_lines::BATCH,
        longest_write.as_millis()
    )?;
    drop(store);
    room_for_a_copy(&path, available)?;
    let started = Instant::now();
    let checkpoint_busy: bool = db.with_conn(|conn| {
        conn.execute_batch("VACUUM")?;
        // The compacted pages are in the `-wal` until a checkpoint writes them back;
        // the file shrinks then. The pragma's first column is 1 when it could not
        // finish because another process has the store open.
        conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
            r.get::<_, i64>(0).map(|busy| busy != 0)
        })
    })?;
    writeln!(out, "vacuum: {} ms", started.elapsed().as_millis())?;
    if checkpoint_busy {
        // The store is compacted and correct, but its file keeps its old size until a
        // later checkpoint, which the module makes while it runs. Said plainly, so the
        // sizes printed below aren't read as a failed compaction.
        writeln!(
            out,
            "checkpoint: not finished, another process has the store open; \
             the file shrinks at a later checkpoint"
        )?;
    }
    let started = Instant::now();
    let problems: Vec<String> = db.with_read(|conn| {
        let mut query = conn.prepare("PRAGMA integrity_check")?;
        let rows = query.query_map([], |r| r.get(0))?.collect();
        rows
    })?;
    let integrity = problems.join("; ");
    writeln!(
        out,
        "integrity_check: {integrity} ({} ms)",
        started.elapsed().as_millis()
    )?;
    drop(db);
    let size_after = size(&path);
    writeln!(
        out,
        "size: {size_before} bytes before, {size_after} bytes after"
    )?;
    if integrity != "ok" {
        return Err(format!("integrity_check failed: {integrity}").into());
    }
    Ok(Report {
        sessions,
        size_before,
        size_after: Some(size_after),
        integrity: Some(integrity),
    })
}

/// `session`'s entry in `sessions`, added empty when it has none yet.
fn found<'a>(sessions: &'a mut BTreeMap<String, Session>, session: &str) -> &'a mut Session {
    sessions
        .entry(session.to_owned())
        .or_insert_with(|| Session {
            session: session.to_owned(),
            ..Session::default()
        })
}

/// What a run would remove, counted on a read-only connection: every live session's dead
/// lines with the rows deleting them removes, and its stale message numbers.
fn count(conn: &Connection) -> Result<Vec<Session>, crate::Error> {
    let mut sessions: BTreeMap<String, Session> = BTreeMap::new();
    for (session, lineage) in dead_lines::dead_lines(conn, None)? {
        let rows = dead_lines::line_rows(conn, &session, &lineage)?;
        let found = found(&mut sessions, &session);
        found.lines += 1;
        found.rows += rows;
    }
    for (session, lineage) in lifetime_numbers::live_sessions(conn)? {
        // Only the current line's entries decide which numbers are stale, so the count
        // is the same before and after the session's dead lines are deleted.
        let tx = conn.unchecked_transaction()?;
        let numbers = Tx::detached(&tx, &session).numbers_off_line(&lineage)?;
        drop(tx);
        if numbers > 0 {
            found(&mut sessions, &session).numbers = numbers;
        }
    }
    Ok(sessions.into_values().collect())
}

/// Print each session's counts and their totals.
fn print(
    out: &mut dyn Write,
    sessions: &[Session],
    took: Duration,
    dry_run: bool,
) -> std::io::Result<()> {
    let (rows, numbers) = if dry_run {
        ("rows to delete", "stale message numbers to forget")
    } else {
        ("rows deleted", "stale message numbers forgotten")
    };
    for session in sessions {
        writeln!(
            out,
            "session {}: {} dead lines, {} {rows}, {} {numbers}",
            session.session, session.lines, session.rows, session.numbers
        )?;
    }
    writeln!(
        out,
        "{} sessions, {} dead lines, {} {rows}, {} {numbers} ({} ms)",
        sessions.len(),
        sessions.iter().map(|s| s.lines).sum::<u64>(),
        sessions.iter().map(|s| s.rows).sum::<u64>(),
        sessions.iter().map(|s| s.numbers).sum::<u64>(),
        took.as_millis()
    )
}

/// The bytes of `path` and of its `-wal`.
fn size(path: &Path) -> u64 {
    let len = |path: &Path| std::fs::metadata(path).map_or(0, |m| m.len());
    len(path) + len(&wal(path))
}

fn wal(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push("-wal");
    PathBuf::from(name)
}

/// Refuse unless the store's folder has room for one more copy of the store and its
/// `-wal`: `VACUUM` writes the whole compacted content again before the old pages go.
fn room_for_a_copy(
    path: &Path,
    available: &dyn Fn(&Path) -> std::io::Result<u64>,
) -> Result<(), crate::Error> {
    let folder = path.parent().unwrap_or(Path::new("."));
    let needed = size(path);
    let free = available(folder)
        .map_err(|e| format!("free space of {} unknown: {e}", folder.display()))?;
    if free < needed {
        return Err(format!(
            "not_enough_space: compacting the store needs {needed} bytes free in {}, {free} are available",
            folder.display()
        )
        .into());
    }
    Ok(())
}

pub(crate) fn open_read_only(path: &Path) -> Result<Connection, String> {
    Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|e| format!("store {}: {e}", path.display()))
}

/// The storage namespace the store records for its owner (`cortexkit_owner`). The store
/// refuses to open under any other as an ownership mismatch, and the daemon's descriptor
/// names `default` for this module's live store. A store another module owns is refused
/// here, before anything is opened for writing.
pub(crate) fn recorded_namespace(path: &Path) -> Result<String, crate::Error> {
    let conn = open_read_only(path)?;
    let (module, namespace): (String, String) = conn
        .query_row(
            "SELECT module_id, storage_namespace FROM cortexkit_owner",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(|e| format!("store {}: no recorded owner: {e}", path.display()))?;
    if module != crate::MODULE_ID {
        return Err(format!(
            "store {} belongs to {module}, not {}",
            path.display(),
            crate::MODULE_ID
        )
        .into());
    }
    Ok(namespace)
}

/// Open the store the way the module does: under its writer lease, with its removals
/// journal replayed. A running module holds the lease, and the open is refused by name.
pub(crate) fn open_leased(
    path: &Path,
    namespace: String,
) -> Result<Arc<cortexkit_store::SqliteStore>, crate::Error> {
    use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
    let descriptor = StorageDescriptor {
        module_id: crate::MODULE_ID.into(),
        storage_namespace: namespace,
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.display().to_string(),
        },
    };
    match crate::removals::open(&descriptor) {
        Ok(store) => Ok(Arc::new(store)),
        Err(cortexkit_store::StoreError::Lease(error)) => Err(format!(
            "module_running: the module holds its store; stop it first ({error})"
        )
        .into()),
        Err(error) => Err(crate::removals::describe(&error).into()),
    }
}

#[cfg(test)]
mod tests;
