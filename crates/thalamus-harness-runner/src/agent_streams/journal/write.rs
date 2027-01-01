//! Writing a chat's database back from its stream, for a restore and for a move.
//!
//! The chat is built whole in a folder beside its place and appears there by one rename.
//! Nothing at the place is written into, replaced or deleted: a folder that is there is
//! renamed first, to a name that says it was set aside and when. A stop between the two
//! renames leaves the chat missing, and the next restore builds it again.
use super::row::Record;
use super::{busy, quoted, schema, ChatFolders, Facts, Held, Input, Key, Row, SourceError};
use crate::agent_data::receive::spool::{self, Records};
use crate::agent_streams::cursor::Position;
use crate::agent_streams::frame::{Frame, Kind};
use crate::agent_streams::sources::Source;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_agent_data::errors::{ErrorBody, RefusalCode};
use rusqlite::Connection;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

/// Why a chat wasn't written or doesn't match its stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refused {
    pub code: &'static str,
    pub message: String,
}

impl Refused {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

const WRITE_FAILED: &str = "agent_stream_write_failed";
pub(crate) const IO: &str = "agent_stream_journal_io";
/// The written database doesn't give the stream's rows back.
pub const DIFFERS: &str = "agent_stream_read_back_differs";

fn failed(error: impl std::fmt::Display) -> Refused {
    Refused::new(WRITE_FAILED, error.to_string())
}

fn io(error: impl std::fmt::Display) -> Refused {
    Refused::new(IO, error.to_string())
}

fn spooled(error: ErrorBody) -> Refused {
    if error.code == RefusalCode::Unavailable {
        io(error.message)
    } else {
        failed(error.message)
    }
}

fn source(error: SourceError) -> Refused {
    match error {
        SourceError::Unsupported { code, message } => Refused::new(code, message),
        SourceError::Busy(message) => io(message),
        SourceError::MoveFileMissing => failed("the chat's database is missing"),
    }
}

/// Take in one frame of a chat kept in a database. A frame that holds none of it is left
/// for the caller.
pub(crate) fn take(
    records: &mut Records,
    info: &mut Option<Vec<u8>>,
    frame: Frame,
) -> Result<(), ErrorBody> {
    match frame.kind {
        Kind::SessionInfo => *info = Some(frame.payload),
        Kind::RecordPut | Kind::RecordRemove => records.apply(frame)?,
        Kind::Blob => {
            #[derive(serde::Deserialize)]
            struct Blob {
                hash: String,
                name: String,
                bytes: String,
            }
            let refuse = |why: &str| {
                crate::agent_data::receive::stage::malformed(format!(
                    "blob frame at {}: {why}",
                    frame.start
                ))
            };
            let blob: Blob = serde_json::from_slice(&frame.payload)
                .map_err(|_| refuse("it isn't a file of a step"))?;
            let bytes = STANDARD
                .decode(&blob.bytes)
                .map_err(|_| refuse("its bytes aren't base64"))?;
            if crate::agent_streams::hash::digest_hex(&bytes) != blob.hash {
                return Err(refuse("its bytes don't have its digest"));
            }
            records.put_file(&blob.name, &bytes)?;
        }
        _ => {}
    }
    Ok(())
}

/// The name a folder at `place` is set aside under.
fn aside_name(place: &Path) -> Option<String> {
    Some(format!("{}{ASIDE}", place.file_name()?.to_str()?))
}

const ASIDE: &str = ".set-aside-";
const MOVE: &str = "-move";

/// The folders set aside from `place`, oldest first.
pub fn set_aside(place: &Path) -> Vec<PathBuf> {
    let (Some(parent), Some(prefix)) = (place.parent(), aside_name(place)) else {
        return Vec::new();
    };
    let mut found: Vec<PathBuf> = std::fs::read_dir(parent)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|entry| {
            entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with(&prefix))
        })
        .map(|entry| entry.path())
        .collect();
    found.sort();
    found
}

/// A checked listing for cleanup. A partly read directory must never decide which copies go.
fn copies(places: &[PathBuf], moving_only: bool) -> std::io::Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    for place in places {
        let (Some(parent), Some(prefix)) = (place.parent(), aside_name(place)) else {
            continue;
        };
        let entries = match std::fs::read_dir(parent) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            let Some(suffix) = name.to_str().and_then(|name| name.strip_prefix(&prefix)) else {
                continue;
            };
            let Some((stamp, rest)) = suffix.split_at_checked(16) else {
                continue;
            };
            if !stamp.bytes().enumerate().all(|(i, byte)| match i {
                8 => byte == b'T',
                15 => byte == b'Z',
                _ => byte.is_ascii_digit(),
            }) {
                continue;
            }
            let (moved, rest) = rest
                .strip_prefix(MOVE)
                .map_or((false, rest), |rest| (true, rest));
            if moving_only && !moved {
                continue;
            }
            let attempt = if rest.is_empty() {
                1
            } else if let Some(attempt) = rest
                .strip_prefix('-')
                .and_then(|s| s.parse::<u64>().ok())
                .filter(|n| *n >= 2)
            {
                attempt
            } else {
                continue;
            };
            if entry.file_type()?.is_dir() {
                found.push((stamp.to_owned(), attempt, entry.path()));
            }
        }
    }
    found.sort_unstable();
    found.dedup();
    Ok(found.into_iter().map(|(_, _, path)| path).collect())
}

/// Collect all known copies for explicit deletion, including copies from a manual restore.
pub fn copies_for_delete(places: &[PathBuf]) -> std::io::Result<Vec<PathBuf>> {
    copies(places, false)
}

/// Only copies marked by a move may be pruned. Keep the newest across both folder names.
pub fn prune_move_copies(places: &[PathBuf]) -> std::io::Result<()> {
    let mut found = copies(places, true)?;
    found.pop();
    for folder in found {
        match std::fs::remove_dir_all(folder) {
            Err(why) if why.kind() != std::io::ErrorKind::NotFound => return Err(why),
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn a_failed_copy_listing_does_not_prune_copies_listed_before_the_failure() {
    let root = tempfile::tempdir().unwrap();
    let base = root.path().join("chat");
    let older = root.path().join("chat.set-aside-20260101T000000Z-move");
    let newest = root.path().join("chat.set-aside-20260102T000000Z-move");
    std::fs::create_dir(&older).unwrap();
    std::fs::create_dir(&newest).unwrap();
    let not_a_directory = root.path().join("not-a-directory");
    std::fs::write(&not_a_directory, "file").unwrap();
    assert!(prune_move_copies(&[base, not_a_directory.join("chat")]).is_err());
    assert!(older.is_dir());
    assert!(newest.is_dir());
}

fn present(path: &Path) -> Result<bool, Refused> {
    match path.symlink_metadata() {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io(error)),
    }
}

fn put_aside(place: &Path, moving: bool) -> Result<PathBuf, Refused> {
    let name = aside_name(place).ok_or_else(|| failed("the chat's folder has no name"))?;
    let stamp = thalamus_high_water::restore_install::utc_stamp(std::time::SystemTime::now());
    let mark = if moving { MOVE } else { "" };
    let mut to = place.with_file_name(format!("{name}{stamp}{mark}"));
    let mut again = 1;
    while present(&to)? {
        again += 1;
        to = place.with_file_name(format!("{name}{stamp}{mark}-{again}"));
    }
    std::fs::rename(place, &to).map_err(io)?;
    tracing::warn!(target: "agent_streams", folder = %place.display(), aside = %to.display(),
        "a chat's folder was set aside so the chat could be written from its stream; it is kept");
    Ok(to)
}

/// What to write, and where.
pub(crate) struct Order<'a> {
    pub host: &'a dyn ChatFolders,
    pub native: &'a str,
    /// The folder the chat gets.
    pub place: &'a Path,
    /// Another folder that holds an earlier copy of the chat, which is set aside too.
    pub earlier: Option<&'a Path>,
    pub info: &'a [u8],
}

/// Write the chat in `records` to its place, and answer the folders that were set aside.
pub(crate) fn write(order: &Order<'_>, records: &mut Records) -> Result<Vec<PathBuf>, Refused> {
    write_chat(order, records, false)
}

pub(crate) fn write_moved(
    order: &Order<'_>,
    records: &mut Records,
) -> Result<Vec<PathBuf>, Refused> {
    write_chat(order, records, true)
}

fn write_chat(
    order: &Order<'_>,
    records: &mut Records,
    moving: bool,
) -> Result<Vec<PathBuf>, Refused> {
    let parent = order
        .place
        .parent()
        .ok_or_else(|| failed("the chat's folder has no parent"))?;
    make_dirs(parent)?;
    // One name for each chat, so what an interrupted attempt left is found and built anew.
    let building = parent.join(format!(".building-{}", order.native));
    match std::fs::remove_dir_all(&building) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(io(error)),
        _ => {}
    }
    let built = build(order, records, &building).and_then(|()| {
        let mut occupied = Vec::new();
        for folder in order.earlier.into_iter().chain([order.place]) {
            if present(folder)? {
                occupied.push(folder);
            }
        }
        let mut aside = Vec::new();
        for folder in occupied {
            order
                .host
                .idle(folder)
                .map_err(|why| Refused::new("agent_stream_chat_runs", why))?;
            aside.push(put_aside(folder, moving)?);
        }
        std::fs::rename(&building, order.place).map_err(io)?;
        sync(parent)?;
        Ok(aside)
    });
    if built.is_err() {
        let _ = std::fs::remove_dir_all(&building);
    }
    built
}

pub(crate) fn make_dirs(folder: &Path) -> Result<(), Refused> {
    let missing: Vec<&Path> = folder
        .ancestors()
        .take_while(|folder| !folder.is_dir())
        .collect();
    for folder in missing.into_iter().rev() {
        crate::private_fs::create_dir(folder).map_err(io)?;
    }
    Ok(())
}

fn sync(folder: &Path) -> Result<(), Refused> {
    thalamus_harness::files::sync_dir(folder).map_err(io)
}

fn build(order: &Order<'_>, records: &mut Records, folder: &Path) -> Result<(), Refused> {
    let facts = Facts::decode(order.info).map_err(failed)?;
    let file = order.host.journal(folder, order.native).map_err(failed)?;
    let parent = file
        .parent()
        .ok_or_else(|| failed("the chat's database has no folder"))?;
    make_dirs(parent)?;
    tables(&file, &facts, records)?;
    for name in records.files().map_err(failed)?.into_keys() {
        let path = order
            .host
            .file(folder, order.native, &name)
            .ok_or_else(|| failed("the stream holds a file of an unknown name"))?;
        let parent = path
            .parent()
            .ok_or_else(|| failed("a step's file has no folder"))?;
        make_dirs(parent)?;
        let bytes = records.file(&name).map_err(spooled)?;
        let mut out = crate::private_fs::create_file(&path).map_err(failed)?;
        std::io::Write::write_all(&mut out, &bytes).map_err(failed)?;
        out.sync_all().map_err(failed)?;
        sync(parent)?;
    }
    order
        .host
        .take_facts(folder, order.place, order.native, &facts.host)
        .map_err(failed)?;
    sync(parent)?;
    sync(folder)
}

fn tables(file: &Path, facts: &Facts, records: &mut Records) -> Result<(), Refused> {
    fill(file, facts, records)?;
    read_back(file, facts, records)
}

/// Build just the tables, without installing a chat, a host layout or attachment files.
/// Display readers can take what they need from the host facts in the stream itself.
pub(in crate::agent_streams) fn private_tables(
    file: &Path,
    info: &[u8],
    records: &mut Records,
) -> Result<serde_json::Map<String, serde_json::Value>, Refused> {
    let facts = Facts::decode(info).map_err(failed)?;
    tables(file, &facts, records)?;
    Ok(facts.host)
}

/// Create the database `file` and insert every row.
fn fill(file: &Path, facts: &Facts, records: &mut Records) -> Result<(), Refused> {
    drop(crate::private_fs::create_file(file).map_err(failed)?);
    let mut conn = Connection::open_with_flags(
        file,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(failed)?;
    cortexkit_store::prepare_sqlite_connection(&conn).map_err(failed)?;
    // The write-ahead log is what lets the stream's own reads leave the agent alone.
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA fullfsync=ON;")
        .map_err(failed)?;
    let tx = conn.transaction().map_err(failed)?;
    let (tables, others): (Vec<&String>, Vec<&String>) = facts
        .statements
        .iter()
        .partition(|sql| creates(sql, "TABLE"));
    for sql in &tables {
        tx.execute(sql, []).map_err(failed)?;
    }
    records
        .visit(&mut 0, usize::MAX, |payload| {
            insert(&tx, payload)
                .map_err(|why| crate::agent_data::receive::failed(WRITE_FAILED, why))
        })
        .map_err(spooled)?;
    // An index is quicker to build over the rows, and a trigger must not run for them.
    for sql in others {
        if !["INDEX", "UNIQUE INDEX", "VIEW", "TRIGGER"]
            .iter()
            .any(|kind| creates(sql, kind))
        {
            return Err(Refused::new(
                super::UNSUPPORTED,
                "the stream holds a statement that creates nothing known",
            ));
        }
        tx.execute(sql, []).map_err(failed)?;
    }
    tx.pragma_update(None, "user_version", facts.user_version)
        .map_err(failed)?;
    tx.commit().map_err(failed)?;
    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
        .map_err(failed)?;
    conn.close().map_err(|(_, error)| failed(error))
}

pub(super) fn creates(sql: &str, kind: &str) -> bool {
    let mut words = sql.split_whitespace();
    words
        .next()
        .is_some_and(|word| word.eq_ignore_ascii_case("CREATE"))
        && kind.split(' ').all(|kind| {
            words
                .next()
                .is_some_and(|word| word.eq_ignore_ascii_case(kind))
        })
}

fn insert(conn: &Connection, payload: &[u8]) -> Result<(), String> {
    let record: Record = serde_json::from_slice(payload).map_err(|error| error.to_string())?;
    let names: Vec<String> = record
        .columns
        .0
        .iter()
        .map(|(name, _)| quoted(name))
        .collect();
    let marks = vec!["?"; names.len()].join(",");
    conn.prepare_cached(&format!(
        "INSERT INTO {}({}) VALUES ({marks})",
        quoted(&record.table),
        names.join(","),
    ))
    .and_then(|mut query| {
        query.execute(rusqlite::params_from_iter(
            record.columns.0.iter().map(|(_, value)| value),
        ))
    })
    .map(|_| ())
    .map_err(|error| error.to_string())
}

/// Read every row of `file` back and compare its form in the stream with the record's.
fn read_back(file: &Path, facts: &Facts, records: &mut Records) -> Result<(), Refused> {
    let reader = crate::host_db::open_readonly(file).map_err(io)?;
    let found = super::read(&reader, schema).map_err(source)?;
    if found.statements.len() != facts.statements.len() || found.user_version != facts.user_version
    {
        return Err(Refused::new(
            DIFFERS,
            "the written database declares other tables",
        ));
    }
    let tables: HashMap<&str, &super::Table> = found
        .tables
        .iter()
        .map(|table| (table.name.as_str(), table))
        .collect();
    let mut held = 0u64;
    for table in &found.tables {
        held += super::read(&reader, |conn| {
            conn.query_row(
                &format!("SELECT count(*) FROM {}", quoted(&table.name)),
                [],
                |row| row.get::<_, i64>(0),
            )
            .map_err(busy)
        })
        .map_err(source)? as u64;
    }
    if held != records.count().map_err(failed)? {
        return Err(Refused::new(
            DIFFERS,
            "the written database holds another number of rows",
        ));
    }
    let mut refused = None;
    let visited = records.visit(&mut 0, usize::MAX, |payload| {
        let same = super::read(&reader, |conn| same_row(conn, &tables, payload)).map_err(source);
        match same {
            Ok(true) => Ok(()),
            Ok(false) => {
                refused = Some(Refused::new(
                    DIFFERS,
                    "a row of the written database isn't the stream's",
                ));
                Err(crate::agent_data::receive::failed(DIFFERS, ""))
            }
            Err(why) => {
                refused = Some(why);
                Err(crate::agent_data::receive::failed(DIFFERS, ""))
            }
        }
    });
    match refused {
        Some(refused) => Err(refused),
        None => visited.map(|_| ()).map_err(spooled),
    }
}

fn same_row(
    conn: &Connection,
    tables: &HashMap<&str, &super::Table>,
    payload: &[u8],
) -> Result<bool, SourceError> {
    let record: Record = serde_json::from_slice(payload).map_err(busy)?;
    let Some(table) = tables.get(record.table.as_str()) else {
        return Ok(false);
    };
    // The record's own columns: a table can have gained one after the row was sent.
    let table = super::Table {
        name: table.name.clone(),
        key: table.key.clone(),
        columns: record
            .columns
            .0
            .iter()
            .map(|(name, _)| name.clone())
            .collect(),
    };
    let columns: Vec<String> = table.columns.iter().map(|name| quoted(name)).collect();
    let mut query = conn
        .prepare_cached(&format!(
            "SELECT {} FROM {} WHERE {}=?1",
            columns.join(","),
            quoted(&table.name),
            quoted(&table.key),
        ))
        .map_err(busy)?;
    let mut rows = query.query([&record.key]).map_err(busy)?;
    let Some(row) = rows.next().map_err(busy)? else {
        return Ok(false);
    };
    Ok(Row::read(&table, row)?.encode(&table.name, &record.id)? == payload)
}

impl Held for spool::RecordSpool {
    fn digests(&self, ids: &[&str]) -> Result<HashMap<String, String>, crate::Error> {
        Ok(spool::lock(self).digests(ids)?)
    }

    fn after(&self, after: &str, limit: usize) -> Result<Vec<String>, crate::Error> {
        Ok(spool::lock(self).ids_after(after, limit)?)
    }
}

/// Whether the chat that `source` names holds exactly what `records` do, after
/// [`Records::index_payloads`]: the producer would find nothing to send.
pub(crate) fn matches(
    host: &dyn ChatFolders,
    source: &Source,
    records: &spool::RecordSpool,
) -> Result<(), Refused> {
    compare(host, source, records, true)
}

/// Verify that replacing the database would not leave out any local row or file.
pub(crate) fn covers(
    host: &dyn ChatFolders,
    source: &Source,
    records: &spool::RecordSpool,
) -> Result<(), Refused> {
    compare(host, source, records, false)
}

fn compare(
    host: &dyn ChatFolders,
    source: &Source,
    records: &spool::RecordSpool,
    check_removals: bool,
) -> Result<(), Refused> {
    let Source::Journal { file, .. } = source else {
        return Err(failed("the chat isn't kept in a database"));
    };
    let rules = host.rules(source).map_err(failed)?;
    let position = Position::Journal {
        keys: BTreeMap::new(),
        count: 0,
        info: None,
        since_snapshot: 0,
        files: spool::lock(records).files().map_err(io)?,
    };
    let mut scan = None;
    loop {
        let produced = super::produce(Input {
            file,
            rules: rules.as_ref(),
            position: &position,
            held: records,
            full_scan: true,
            scan,
            check_removals,
            missing_file: crate::agent_streams::files::MissingFile::RefuseMove,
            // The chat's facts always go out from an empty position, and aren't rows.
            // A difference is refused at once, so little of one is ever held.
            budget: 64 * 1024 * 1024,
            partial: None,
        })
        .map_err(self::source)?;
        if produced
            .frames
            .iter()
            .any(|frame| frame.kind != Kind::SessionInfo)
        {
            return Err(Refused::new(
                DIFFERS,
                "the chat's database differs from the stream",
            ));
        }
        if produced.caught_up {
            return Ok(());
        }
        scan = produced.scan;
    }
}

/// Where a producer goes on from the chat it finds in `file`, which holds exactly
/// `records` after [`Records::index_payloads`].
pub(crate) fn position(
    file: &Path,
    info: &[u8],
    records: &spool::RecordSpool,
) -> Result<Position, Refused> {
    let keys = newest_keys(file)?;
    let records = spool::lock(records);
    Ok(Position::Journal {
        keys,
        count: records.count().map_err(io)?,
        info: Some(crate::agent_streams::hash::digest_hex(info)),
        since_snapshot: 0,
        files: records.files().map_err(io)?,
    })
}

/// The highest key of every table of the database `file`.
pub(crate) fn newest_keys(file: &Path) -> Result<BTreeMap<String, Key>, Refused> {
    let reader = crate::host_db::open_readonly(file).map_err(io)?;
    super::read(&reader, |conn| {
        let mut keys = BTreeMap::new();
        for table in schema(conn)?.tables {
            if let Some(newest) = super::newest(conn, &table, None)? {
                keys.insert(table.name, newest);
            }
        }
        Ok(keys)
    })
    .map_err(source)
}

/// Whether the database `file` is whole and has at least the steps up to `newest`, the
/// newest that the stream holds. An error when that can't be told now.
pub(crate) fn whole(file: &Path, steps: &str, newest: Option<&Key>) -> Result<bool, String> {
    if !file.try_exists().map_err(|error| error.to_string())? {
        return Ok(false);
    }
    let damaged = cortexkit_store::sqlite_error_is_damaged;
    let reader = match crate::host_db::open_readonly(file) {
        Ok(reader) => reader,
        Err(error) => {
            return match error.downcast_ref::<rusqlite::Error>() {
                Some(error) if damaged(error) => Ok(false),
                _ => Err(error.to_string()),
            }
        }
    };
    let checked = reader.read(|conn| {
        let check = conn
            .query_row("PRAGMA quick_check(1)", [], |row| row.get::<_, String>(0))
            .and_then(|answer| {
                let held: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
                    [steps],
                    |row| row.get(0),
                )?;
                Ok(answer == "ok" && held)
            });
        match check {
            Ok(false) => Ok(Some(false)),
            Ok(true) => Ok(None),
            Err(error) if damaged(&error) => Ok(Some(false)),
            Err(error) => Err(error.into()),
        }
    });
    if let Some(answer) = checked.map_err(|error| error.to_string())? {
        return Ok(answer);
    }
    let found = super::read(&reader, |conn| {
        let schema = schema(conn)?;
        let table = schema
            .tables
            .iter()
            .find(|table| table.name == steps)
            .ok_or_else(|| busy("the chat's database has no steps"))?;
        super::newest(conn, table, None)
    });
    match found {
        Ok(found) => Ok(found.as_ref() >= newest),
        Err(SourceError::Unsupported { message, .. }) | Err(SourceError::Busy(message)) => {
            Err(message)
        }
        Err(SourceError::MoveFileMissing) => Ok(false),
    }
}
