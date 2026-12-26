//! Preparing a chat that OpenCode 1 has the newest state of: every chat of a store that only
//! OpenCode 1 has opened, and in a store that OpenCode 2 has converted, each chat that was
//! started or went on in OpenCode 1 afterwards ([`opencode1::origin`]). The chat alone is copied
//! into a database in the preparation's private folder, OpenCode 2 converts that copy, and
//! what it holds then is read and sealed like a chat of OpenCode 2. The person's own store
//! is only read. The copy is deleted however the preparation ends.

use super::{
    blocking, clean, internal, not_found, opencode2::read_error, preflight, running::Job, seal,
    source_changed, unsupported, Destination, Gate, Prepared,
};
use crate::runner::{
    import::list::{
        opencode1::{self, Origin},
        opencode2,
    },
    move_hosts::{Conversion, MoveHosts, NotConverted, Stop},
    Refusal, Runner,
};
use rusqlite::{params_from_iter, types::ToSqlOutput, Connection, ErrorCode, OptionalExtension};
use serde_json::{json, Value};
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::sync::Semaphore;

#[cfg(test)]
#[path = "install_opencode1_tests.rs"]
mod tests;

/// The longest one conversion may take. A chat of 120,000 messages takes two and a half
/// minutes on a small server.
pub const LIMIT: Duration = Duration::from_secs(15 * 60);
/// Free space asked for beside three times the chat: the copy, and what OpenCode writes
/// while it converts it.
const SPARE_BYTES: u64 = 200_000_000;
/// About what a row takes beside its `data`.
const ROW_BYTES: u64 = 200;
/// The copy's folder in the preparation's staging folder.
const FOLDER: &str = "convert";
/// How often the copy is started over when OpenCode 1 opened or closed the store meanwhile.
const READS: u32 = 3;
/// The `+` keeps SQLite to the index on the message: the one on the chat would read all parts
/// of the chat again for each message.
const PARTS_OF_MESSAGE: &str = "WHERE message_id=?1 AND +session_id=?2";

/// Whether the chat `native` of the store at `location` is read from OpenCode 1's tables. A
/// store that is busy or can't be read is an error: taken for a no, a chat that OpenCode 2
/// doesn't know would be refused as not found, and that answer is kept.
pub(super) fn is_source(location: &Path, native: &str) -> Result<bool, Refusal> {
    let origin = opencode2::open_store(location)
        .and_then(|store| store.read(|conn| Ok(opencode1::origin(conn, native)?)))
        .map_err(read_error)?;
    Ok(origin != Origin::OpenCode2)
}

pub(super) struct Work {
    pub hosts: Arc<dyn MoveHosts>,
    pub dest: Destination,
    pub root: PathBuf,
    /// The person's own store.
    pub store: PathBuf,
    pub native: String,
    pub floor: u64,
    pub line: Arc<Semaphore>,
}

type Outcome = Result<(Prepared, Value), Refusal>;

/// Check the destination, then copy, convert and seal the chat. By the end the program that
/// was started for it has ended and the copy is deleted, whatever the outcome.
pub(super) async fn run(
    runner: Weak<Runner>,
    gate: Gate,
    work: Work,
    job: Arc<Job>,
    stop: Stop,
    before_check: impl FnOnce() + Send + 'static,
) -> Result<(Gate, Outcome), Refusal> {
    let mut outcome = attempt(&runner, &work, &job, &stop, before_check).await;
    if stop.stopped() {
        outcome = Err(cancelled());
    }
    // Only a sealed chat stays in the staging folder, without its copy.
    let left = match &outcome {
        Ok(_) => work.dest.staging.join(FOLDER),
        Err(_) => work.dest.staging.clone(),
    };
    let (gate, removed) = blocking(gate, move || remove(&left)).await?;
    if let Err(error) = removed {
        tracing::warn!(target: "import", %error, session = %work.native,
            "the copy of a chat of OpenCode 1 was not deleted; the cleanup pass tries again");
        if outcome.is_ok() {
            outcome = Err(internal("the copy of a converted chat was not deleted"));
        }
    }
    if let Err(refusal) = &outcome {
        tracing::warn!(target: "import", session = %work.native, code = %refusal.code,
            "a chat of OpenCode 1 was not prepared");
    }
    Ok((gate, outcome))
}

async fn attempt(
    runner: &Weak<Runner>,
    work: &Work,
    job: &Arc<Job>,
    stop: &Stop,
    before_check: impl FnOnce() + Send + 'static,
) -> Outcome {
    if let Some(runner) = runner.upgrade() {
        tokio::select! {
            biased;
            () = stop.wait() => return Err(cancelled()),
            free = preflight(&runner, work.hosts.as_ref(), &work.root, &work.dest, &work.native) => free?,
        }
    }
    let _turn = tokio::select! {
        biased;
        () = stop.wait() => return Err(cancelled()),
        turn = work.line.clone().acquire_owned() => turn.map_err(internal)?,
    };
    let folder = work.dest.staging.join(FOLDER);
    let database = folder.join("copy.db");
    {
        let (staging, folder, database) =
            (work.dest.staging.clone(), folder.clone(), database.clone());
        let (store, native) = (work.store.clone(), work.native.clone());
        let (job, stop) = (job.clone(), stop.clone());
        off_thread(move || {
            clean(&staging).map_err(internal)?;
            fs::create_dir_all(&folder).map_err(internal)?;
            copy_chat(&store, &native, &database, &job, &stop, free_bytes)
        })
        .await??;
    }
    let converted = work
        .hosts
        .convert_opencode(Conversion {
            folder,
            database,
            stop: stop.clone(),
            limit: LIMIT,
        })
        .await
        .map_err(|why| not_converted(&work.native, why))?;
    let (hosts, dest, root, native, floor) = (
        work.hosts.clone(),
        work.dest.clone(),
        work.root.clone(),
        work.native.clone(),
        work.floor,
    );
    off_thread(move || {
        seal(
            hosts.as_ref(),
            &dest,
            &root,
            Some(&converted),
            &native,
            floor,
            before_check,
        )
        // The copy has one chat and one user, so these say that OpenCode left something out.
        .map_err(|refusal| match refusal.code.as_str() {
            "not_found" | "host_unavailable" | "source_changed" => {
                failed(&native, &format!("the converted copy: {}", refusal.message))
            }
            _ => refusal,
        })
    })
    .await?
}

fn free_bytes(folder: &Path) -> io::Result<u64> {
    #[cfg(any(test, feature = "test-seams"))]
    if let Some(free) = *FREE_BYTES_FOR_TEST.lock().unwrap() {
        return Ok(free);
    }
    thalamus_harness::background::available_bytes(folder)
}

#[cfg(any(test, feature = "test-seams"))]
static FREE_BYTES_FOR_TEST: std::sync::Mutex<Option<u64>> = std::sync::Mutex::new(None);

/// Say how much space is free, for a test in a process of its own.
#[cfg(any(test, feature = "test-seams"))]
pub fn free_bytes_for_test(free: Option<u64>) {
    *FREE_BYTES_FOR_TEST.lock().unwrap() = free;
}

/// The copy alone, for a test that compares what OpenCode makes of it.
#[cfg(any(test, feature = "test-seams"))]
pub fn copy_for_test(store: &Path, native: &str, to: &Path) -> Result<(), Refusal> {
    let (_keep, stop) = Stop::new();
    copy_chat(store, native, to, &Job::new("test"), &stop, |_| {
        Ok(u64::MAX)
    })
}

async fn off_thread<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Refusal> {
    tokio::task::spawn_blocking(work).await.map_err(internal)
}

/// Windows lets go of a file only a moment after the process that had it open is gone.
fn remove(folder: &Path) -> io::Result<()> {
    let mut left = 20;
    loop {
        match clean(folder) {
            Err(_) if left > 0 => left -= 1,
            result => return result,
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn not_converted(native: &str, why: NotConverted) -> Refusal {
    match why {
        NotConverted::Stopped => cancelled(),
        NotConverted::Refused(refusal) => refusal,
        NotConverted::Failed(reason) => failed(native, &reason),
        NotConverted::TimedOut => {
            tracing::warn!(target: "import", session = %native, limit_s = LIMIT.as_secs(),
                "OpenCode was stopped because it didn't finish converting a chat");
            Refusal::new(
                "conversion_timed_out",
                "OpenCode didn't finish converting this chat within 15 minutes. \
                 The chat in OpenCode 1 is unchanged.",
                None,
            )
        }
    }
}

/// `reason` is for the log and must not quote the chat.
fn failed(native: &str, reason: &str) -> Refusal {
    tracing::warn!(target: "import", session = %native, reason,
        "a chat of OpenCode 1 could not be converted");
    Refusal::new(
        "conversion_failed",
        "This chat couldn't be converted from OpenCode 1. The chat in OpenCode 1 is unchanged.",
        None,
    )
}

pub(super) fn cancelled() -> Refusal {
    Refusal::new(
        "cancelled",
        "The preparation of this chat was cancelled.",
        None,
    )
}

fn no_space(needed: u64, available: u64) -> Refusal {
    let gigabytes = |bytes: u64| format!("{:.1} GB", bytes as f64 / 1e9);
    Refusal::new(
        "not_enough_space",
        &format!(
            "Preparing this chat needs {} of free disk space, and only {} are free.",
            gigabytes(needed),
            gigabytes(available)
        ),
        Some(json!({"needed_bytes": needed, "available_bytes": available})),
    )
}

/// Copy the chat `native` from `store` into the new database `to`, from one read
/// transaction, so OpenCode 1 may go on writing meanwhile.
fn copy_chat(
    store: &Path,
    native: &str,
    to: &Path,
    job: &Job,
    stop: &Stop,
    available: impl Fn(&Path) -> io::Result<u64>,
) -> Result<(), Refusal> {
    let mut reads = 1;
    loop {
        let copied = opencode2::open_store(store)
            .and_then(|db| db.read(|conn| Ok(copy(conn, native, to, job, stop, &available))))
            .map_err(read_error);
        match copied {
            // The reader saw the store's files appear, go or change under it.
            Err(refusal) if refusal.code == "source_changed" && reads < READS => {
                reads += 1;
                match fs::remove_file(to) {
                    Err(error) if error.kind() != io::ErrorKind::NotFound => {
                        return Err(internal(error))
                    }
                    _ => {}
                }
                std::thread::sleep(Duration::from_millis(200));
            }
            copied => return copied?,
        }
    }
}

fn copy(
    store: &Connection,
    native: &str,
    to: &Path,
    job: &Job,
    stop: &Stop,
    available: &impl Fn(&Path) -> io::Result<u64>,
) -> Result<(), Refusal> {
    let bad = |error: rusqlite::Error| match error.sqlite_error_code() {
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => source_changed(),
        _ => failed(native, &format!("the chat's rows can't be read: {error}")),
    };
    let tx = store.unchecked_transaction().map_err(bad)?;
    if opencode1::origin(&tx, native).map_err(bad)? == Origin::OpenCode2 {
        return Err(source_changed());
    }
    let version: Option<Option<String>> = tx
        .query_row(
            "SELECT version FROM session WHERE id=?1 AND parent_id IS NULL",
            [native],
            |row| row.get(0),
        )
        .optional()
        .map_err(bad)?;
    let version = version.ok_or_else(not_found)?;
    if !version.is_some_and(|version| opencode2::stable_open_code_1(&version)) {
        return Err(unsupported(opencode2::unproven_version()));
    }
    let index = opencode1::message_index(&tx).map_err(bad)?;
    let size = |table: &str| {
        tx.query_row(
            &format!(
                "SELECT COUNT(*), COALESCE(SUM(octet_length(data)), 0) FROM {table} WHERE session_id=?1"
            ),
            [native],
            |row| Ok((row.get::<_, i64>(0)?.unsigned_abs(), row.get::<_, i64>(1)?.unsigned_abs())),
        )
        .map_err(bad)
    };
    let (mut messages, mut bytes) = size(&format!("message INDEXED BY {index}"))?;
    let (parts, part_bytes) = size("part")?;
    // OpenCode 1 keeps a chat made through its newer API in `session_message` alone.
    // OpenCode 2 takes such rows over as they are, but only for a chat without a row in
    // `message`. They are copied for the same chats, so the result is the same.
    let api = messages == 0 && opencode1::has(&tx, "table", "session_message").map_err(bad)?;
    if api {
        (messages, bytes) = size("session_message")?;
    }
    job.copying(messages);
    let rows = bytes + part_bytes + (messages + parts) * ROW_BYTES;
    let needed = rows.saturating_mul(3).saturating_add(SPARE_BYTES);
    let folder = to
        .parent()
        .ok_or_else(|| internal("a copy without a folder"))?;
    let free = available(folder).map_err(internal)?;
    if free < needed {
        return Err(no_space(needed, free));
    }

    let mut copy = Copy {
        from: &tx,
        to: Connection::open(to).map_err(internal)?,
        stop,
    };
    let done = copy.fill(native, &index, api, job);
    done.map_err(|error| match error {
        Stopped::Cancelled => cancelled(),
        Stopped::Sql(error) if error.sqlite_error_code() == Some(ErrorCode::DiskFull) => {
            no_space(needed, available(folder).unwrap_or(0))
        }
        Stopped::Sql(error) => bad(error),
    })
}

enum Stopped {
    Cancelled,
    Sql(rusqlite::Error),
}

impl From<rusqlite::Error> for Stopped {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sql(error)
    }
}

struct Copy<'a> {
    from: &'a Connection,
    to: Connection,
    stop: &'a Stop,
}

impl Copy<'_> {
    fn fill(&mut self, native: &str, index: &str, api: bool, job: &Job) -> Result<(), Stopped> {
        // A copy that is not finished is thrown away, so nothing has to survive a crash.
        self.to.execute_batch(
            "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA foreign_keys=OFF;
             PRAGMA cache_size=-8192; BEGIN",
        )?;
        self.create("table")?;
        // Not `kv`: with the record there that the store is converted, OpenCode 2 would leave
        // the copy as it is.
        for table in ["migration", "__drizzle_migrations"] {
            if opencode1::has(self.from, "table", table)? {
                self.rows(table, "*", "", [], |_, _| Ok(()))?;
            }
        }
        self.rows("session", "*", "WHERE id=?1", [native], |_, _| Ok(()))?;
        self.rows(
            "project",
            "*",
            "WHERE id=(SELECT project_id FROM session WHERE id=?1)",
            [native],
            |_, _| Ok(()),
        )?;
        // OpenCode's converter reads messages and parts without an order of its own, so
        // they keep the row ids that decide it.
        self.rows(
            "message",
            "rowid, *",
            &format!("INDEXED BY {index} WHERE session_id=?1"),
            [native],
            |copy, message| {
                let id: String = message.get("id")?;
                copy.rows(
                    "part",
                    "rowid, *",
                    PARTS_OF_MESSAGE,
                    [id.as_str(), native],
                    |_, _| Ok(()),
                )?;
                job.copied_one();
                Ok(())
            },
        )?;
        if api {
            self.rows(
                "session_message",
                "rowid, *",
                "WHERE session_id=?1",
                [native],
                |_, _| {
                    job.copied_one();
                    Ok(())
                },
            )?;
            if opencode1::has(self.from, "table", "event_sequence")? {
                self.rows(
                    "event_sequence",
                    "*",
                    "WHERE aggregate_id=?1",
                    [native],
                    |_, _| Ok(()),
                )?;
            }
        }
        self.create("index")?;
        let version: i64 = self
            .from
            .query_row("PRAGMA user_version", [], |row| row.get(0))?;
        self.to.pragma_update(None, "user_version", version)?;
        self.to.execute_batch("COMMIT")?;
        Ok(())
    }

    /// Create the store's ordinary tables or its indexes. OpenCode plugins can add to the
    /// store. Virtual tables (which have no root page), views and triggers stay out, and what
    /// SQLite can't create here is left out: OpenCode's own tables need none of that. If one of
    /// those is missing nevertheless, copying a row into it fails.
    fn create(&self, kind: &str) -> Result<(), Stopped> {
        let mut statements = self.from.prepare(
            "SELECT name, sql FROM main.sqlite_schema
             WHERE type=?1 AND rootpage>0 AND sql IS NOT NULL
                AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\'
             ORDER BY rowid",
        )?;
        let mut statements = statements.query([kind])?;
        while let Some(row) = statements.next()? {
            let (name, sql): (String, String) = (row.get(0)?, row.get(1)?);
            if let Err(error) = self.to.execute_batch(&sql) {
                tracing::warn!(target: "import", kind, %name, %error,
                    "a part of a store of OpenCode 1 is not copied");
            }
        }
        Ok(())
    }

    /// Copy the rows of `table` that `filter` names, one at a time, with every value as it is
    /// stored, and call `then` after each.
    fn rows<const N: usize>(
        &self,
        table: &str,
        columns: &str,
        filter: &str,
        key: [&str; N],
        mut then: impl FnMut(&Self, &rusqlite::Row<'_>) -> Result<(), Stopped>,
    ) -> Result<(), Stopped> {
        let mut read = self
            .from
            .prepare_cached(&format!("SELECT {columns} FROM main.\"{table}\" {filter}"))?;
        let names: Vec<_> = read
            .column_names()
            .map(|name| format!("\"{}\"", name.replace('"', "\"\"")))
            .collect();
        let mut write = self.to.prepare_cached(&format!(
            "INSERT INTO \"{table}\" ({}) VALUES ({})",
            names.join(","),
            vec!["?"; names.len()].join(",")
        ))?;
        let mut rows = read.query(params_from_iter(key))?;
        while let Some(row) = rows.next()? {
            if self.stop.stopped() {
                return Err(Stopped::Cancelled);
            }
            let values = (0..names.len())
                .map(|column| row.get_ref(column).map(ToSqlOutput::Borrowed))
                .collect::<rusqlite::Result<Vec<_>>>()?;
            write.execute(params_from_iter(values))?;
            then(self, row)?;
        }
        Ok(())
    }
}
