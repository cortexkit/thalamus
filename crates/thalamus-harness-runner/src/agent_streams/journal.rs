//! The journal source: a chat that its agent keeps in one SQLite database of its own.
//!
//! The database is rewritten in place, so its rows are streamed and not its bytes. Every
//! table but SQLite's own goes out, taken from the database's schema, so a table or column
//! that a newer agent adds is covered without a change here. Each row is one `record_put`
//! under the id `<table>/<key>`; its payload names the table, the key and every column
//! ([`row`]). `session_info` holds what a rebuild needs besides the rows ([`facts`]).
//!
//! What a row means only the host knows. It answers through [`JournalRules`]: which table
//! holds the chat's steps, whether a step is finished, and what the step held before the
//! agent emptied it. This module knows SQLite and nothing about any agent.
//!
//! A pass opens the database read-only, reads it a page at a time and holds no lock of the
//! session. Rows are compared with the stream by their digests, so a chat's size never
//! decides how much memory a pass takes.
use super::cursor::{Cursors, IdChanges, Partial, Position, Put};
use super::frame::{self, Kind};
use super::sources::{Out, Produced, SourceError};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use rusqlite::Connection;
use serde_json::{json, Map, Value as Json};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

mod facts;
mod row;
#[cfg(test)]
mod tests;
pub(crate) mod write;

pub use facts::{Facts, CONVERSATION};
pub use row::{Key, Row};
pub use rusqlite::types::Value as Column;
pub use write::{copies_for_delete, prune_move_copies, set_aside};

/// The code a stream stops with when a database has a shape that can't be carried whole.
pub const UNSUPPORTED: &str = "agent_stream_unsupported_journal";

/// Rows one page reads at most.
const PAGE_ROWS: usize = 256;
/// A page ends once its rows hold this much, so 256 large rows are never held together.
const PAGE_BYTES: usize = 4 * 1024 * 1024;
/// How many of a table's newest streamed rows every pass compares. Older rows are compared
/// at a run's end and at the producer's start.
const RECENT_ROWS: usize = 64;
/// What one pass of a full comparison reads before it lets other streams go on.
const SCAN_BYTES: u64 = 64 * 1024 * 1024;
/// How many record ids one removal frame or one comparison of ids takes.
const PAGE_IDS: usize = 1024;

/// How a row of the table of steps stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stand {
    /// The agent still writes it.
    Open,
    /// It holds what the agent stored: as it is, or because what the agent took away since
    /// was saved before and is in the row again.
    Finished,
    /// The agent took its content away, and nothing was saved of it.
    Emptied,
}

/// A file that belongs to a step and lies beside the database.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepFile {
    /// The name the file goes by in the stream, which [`ChatFolders::file`] maps back to a
    /// place.
    pub name: String,
    pub path: PathBuf,
    pub mime: String,
}

/// Why [`JournalRules::facts`] has none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NoFacts {
    /// A later pass may read them.
    Later(String),
    /// A rebuild would be wrong without what is missing: the stream stops by this name.
    Missing { code: &'static str, message: String },
}

/// What only the host of a chat knows about its database.
pub trait JournalRules: Send + Sync {
    /// The table that holds the chat's steps in the order of their keys.
    fn steps(&self) -> &str;
    /// The members of `session_info` that the host adds.
    fn facts(&self) -> Result<Map<String, Json>, NoFacts>;
    /// How the step in `row` stands. A row that the agent emptied gets back what was saved of
    /// it.
    fn stand(&self, row: &mut Row) -> std::io::Result<Stand>;
    /// The row of `table`, which isn't the table of steps, without what the agent takes out of
    /// it as soon as it writes the next one. `None` when there is nothing to take out. Some
    /// agents keep a whole model request in their newest row and shorten that row at the next
    /// request. A stream that took such rows as they are would get the whole chat again with
    /// every request.
    fn shorten(&self, _table: &str, _row: &Row) -> Option<Row> {
        None
    }
    /// The files that the step in `row` names. `InvalidData` says that the step can't be read.
    /// With any other error it isn't known which files there are, so the step isn't sent yet.
    fn files(&self, row: &Row) -> std::io::Result<Vec<StepFile>>;
}

/// Where a host keeps such chats, and what it adds to one that is written back.
#[async_trait::async_trait]
pub trait ChatFolders: Send + Sync {
    /// The folder that holds a folder for each chat.
    fn root(&self) -> &Path;
    /// The folder of the chat whose database is `file`.
    fn folder(&self, file: &Path) -> Option<PathBuf>;
    /// The place of the database of chat `native` in `folder`.
    fn journal(&self, folder: &Path, native: &str) -> Result<PathBuf, String>;
    /// The place of the file `name` ([`StepFile::name`]) of chat `native` in `folder`.
    /// `None` for a name that the host never gives.
    fn file(&self, folder: &Path, native: &str, name: &str) -> Option<PathBuf>;
    /// The table of steps ([`JournalRules::steps`]).
    fn steps(&self) -> &'static str;
    /// The key of the step of chat `native` that the runner's index names `mid`.
    fn step(&self, native: &str, mid: &str) -> Option<Key>;
    /// Refuses, saying why, while an agent runs for the chat in `folder`.
    fn idle(&self, folder: &Path) -> Result<(), String>;
    /// The source of chat `native` in `folder`, whose facts ([`JournalRules::facts`]) are
    /// `facts`.
    fn source(
        &self,
        folder: &Path,
        native: &str,
        facts: &Map<String, Json>,
    ) -> Result<super::sources::Source, String>;
    /// Take over what [`JournalRules::facts`] sent for chat `native`. Its database is already
    /// written to `folder`, which will be renamed to `place`.
    fn take_facts(
        &self,
        folder: &Path,
        place: &Path,
        native: &str,
        facts: &Map<String, Json>,
    ) -> Result<(), String>;
    /// The rules for the chat that `source` names. It can read a large file.
    fn rules(&self, source: &super::sources::Source) -> Result<Arc<dyn JournalRules>, String>;
    /// Get ready to take a chat in, once before [`Self::take_facts`].
    async fn prepare(&self) -> Result<(), cortexkit_role_agent_data::errors::ErrorBody> {
        Ok(())
    }
    /// The version of the program that a chat would be started with now; `None` when this
    /// computer has none.
    async fn version(&self) -> Result<Option<String>, String>;
}

/// The record ids a stream holds, as a comparison asks for them.
pub(crate) trait Held {
    /// The digest of each of `ids` that the stream holds.
    fn digests(&self, ids: &[&str]) -> Result<HashMap<String, String>, crate::Error>;
    /// Up to `limit` ids after `after`, in the order of their bytes.
    fn after(&self, after: &str, limit: usize) -> Result<Vec<String>, crate::Error>;
}

/// The ids recorded with a stream's cursor.
pub(crate) struct Streamed<'a> {
    pub cursors: &'a Cursors,
    pub session_ref: &'a str,
}

impl Held for Streamed<'_> {
    fn digests(&self, ids: &[&str]) -> Result<HashMap<String, String>, crate::Error> {
        self.cursors.digests(self.session_ref, ids)
    }

    fn after(&self, after: &str, limit: usize) -> Result<Vec<String>, crate::Error> {
        self.cursors.ids_after(self.session_ref, after, limit)
    }
}

/// Where a full comparison that several passes share goes on: in this table, after this key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Scan {
    table: String,
    after: Option<Key>,
}

pub(crate) struct Input<'a> {
    pub file: &'a Path,
    pub rules: &'a dyn JournalRules,
    pub position: &'a Position,
    pub held: &'a dyn Held,
    /// Compare every row, not only the newest of each table.
    pub full_scan: bool,
    /// Where an earlier pass left this full comparison.
    pub scan: Option<Scan>,
    /// Look for rows that are gone anywhere, not only at the end of a table.
    pub check_removals: bool,
    pub missing_file: super::files::MissingFile,
    pub budget: u64,
    pub partial: Option<&'a Partial>,
}

/// One table as its database declares it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Table {
    pub name: String,
    pub key: String,
    pub columns: Vec<String>,
}

pub(crate) struct Schema {
    pub tables: Vec<Table>,
    /// What creates the database again, in the order it was declared in.
    pub statements: Vec<String>,
    pub user_version: i64,
}

fn unsupported(message: impl Into<String>) -> SourceError {
    SourceError::Unsupported {
        code: UNSUPPORTED,
        message: message.into(),
    }
}

fn busy(error: impl std::fmt::Display) -> SourceError {
    SourceError::Busy(error.to_string())
}

/// `name` as an SQL identifier.
pub(crate) fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// `<table>/<key>`, the record id of a row.
pub(crate) fn record_id(table: &str, key: &Key) -> String {
    format!("{table}/{key}")
}

/// What `conn`'s database declares, or why its rows can't be carried whole.
pub(crate) fn schema(conn: &Connection) -> Result<Schema, SourceError> {
    let user_version = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(busy)?;
    let declared: Vec<(String, String, Option<String>)> = conn
        .prepare("SELECT type, name, sql FROM sqlite_schema ORDER BY rowid")
        .and_then(|mut query| {
            query
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
                .collect()
        })
        .map_err(busy)?;
    let mut tables = Vec::new();
    let mut statements = Vec::new();
    for (kind, name, sql) in declared {
        // SQLite makes these itself, along with what they belong to.
        let (false, Some(sql)) = (name.starts_with("sqlite_"), sql) else {
            continue;
        };
        if kind == "table" {
            if sql.to_ascii_uppercase().starts_with("CREATE VIRTUAL") {
                return Err(unsupported(format!("{name} is a virtual table")));
            }
            tables.push(table(conn, name)?);
        }
        statements.push(sql);
    }
    Ok(Schema {
        tables,
        statements,
        user_version,
    })
}

fn table(conn: &Connection, name: String) -> Result<Table, SourceError> {
    // A generated column (hidden 2 or 3) is computed again from the others.
    let columns: Vec<(String, i64, i64)> = conn
        .prepare("SELECT name, pk, hidden FROM pragma_table_xinfo(?1) ORDER BY cid")
        .and_then(|mut query| {
            query
                .query_map([&name], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
                .collect()
        })
        .map_err(busy)?;
    let mut keys = columns.iter().filter(|(_, pk, _)| *pk > 0);
    let (Some((key, _, _)), None) = (keys.next(), keys.next()) else {
        return Err(unsupported(format!(
            "table {name} has no primary key of one column"
        )));
    };
    if name.contains('/') {
        return Err(unsupported(format!("table name {name} holds a slash")));
    }
    Ok(Table {
        key: key.clone(),
        columns: columns
            .iter()
            .filter(|(_, _, hidden)| *hidden == 0)
            .map(|(column, _, _)| column.clone())
            .collect(),
        name,
    })
}

/// The rows of `table` with a key after `after`, in the order of their keys: at most
/// [`PAGE_ROWS`], and no more once they hold [`PAGE_BYTES`].
fn page(conn: &Connection, table: &Table, after: Option<&Key>) -> Result<Vec<Row>, SourceError> {
    let columns: Vec<String> = table.columns.iter().map(|column| quoted(column)).collect();
    let key = quoted(&table.key);
    let bound = if after.is_some() {
        format!("WHERE {key} > ?1")
    } else {
        // Every row, one without a key too: reading that one names it.
        "WHERE ?1 IS NULL".to_owned()
    };
    let mut query = conn
        .prepare_cached(&format!(
            "SELECT {} FROM {} {bound} ORDER BY {key} LIMIT {PAGE_ROWS}",
            columns.join(","),
            quoted(&table.name),
        ))
        .map_err(busy)?;
    let mut rows = query.query([after]).map_err(busy)?;
    let mut found = Vec::new();
    let mut held = 0;
    while let Some(row) = rows.next().map_err(busy)? {
        let row = Row::read(table, row)?;
        held += row.size();
        found.push(row);
        if held >= PAGE_BYTES {
            break;
        }
    }
    #[cfg(test)]
    LARGEST_PAGE.with(|largest| largest.set(largest.get().max(held)));
    Ok(found)
}

// For tests: what the largest page read on this thread held.
#[cfg(test)]
thread_local!(static LARGEST_PAGE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) });

/// The key that `RECENT_ROWS` rows up to `through` come after, `None` for the table's start.
fn recent(conn: &Connection, table: &Table, through: &Key) -> Result<Option<Key>, SourceError> {
    let (key, name) = (quoted(&table.key), quoted(&table.name));
    one_key(
        conn,
        &format!("SELECT {key} FROM {name} WHERE {key} <= ?1 ORDER BY {key} DESC LIMIT 1 OFFSET {RECENT_ROWS}"),
        &[through],
    )
}

/// The highest key of `table`, or the highest before `before`.
fn newest(
    conn: &Connection,
    table: &Table,
    before: Option<&Key>,
) -> Result<Option<Key>, SourceError> {
    let (key, name) = (quoted(&table.key), quoted(&table.name));
    match before {
        Some(before) => one_key(
            conn,
            &format!("SELECT max({key}) FROM {name} WHERE {key} < ?1"),
            &[before],
        ),
        None => one_key(conn, &format!("SELECT max({key}) FROM {name}"), &[]),
    }
}

fn one_key(conn: &Connection, sql: &str, args: &[&Key]) -> Result<Option<Key>, SourceError> {
    let found = conn
        .prepare_cached(sql)
        .and_then(|mut query| {
            let mut rows = query.query(rusqlite::params_from_iter(args.iter()))?;
            rows.next()?
                .map(|row| row.get::<_, rusqlite::types::Value>(0))
                .transpose()
        })
        .map_err(busy)?;
    match found {
        None | Some(rusqlite::types::Value::Null) => Ok(None),
        Some(value) => Key::of(value).map(Some),
    }
}

/// Which of `keys` are in `table`.
fn present(conn: &Connection, table: &Table, keys: &[Key]) -> Result<Vec<Key>, SourceError> {
    let key = quoted(&table.key);
    let mut query = conn
        .prepare_cached(&format!(
            "SELECT 1 FROM {} WHERE {key} = ?1",
            quoted(&table.name)
        ))
        .map_err(busy)?;
    let mut found = Vec::new();
    for key in keys {
        if query.exists([key]).map_err(busy)? {
            found.push(key.clone());
        }
    }
    Ok(found)
}

/// The frames of one pass, and the position they lead to.
struct Pass<'a> {
    partial: Option<&'a Partial>,
    frames: Vec<Out>,
    after: Position,
    used: u64,
    budget: u64,
}

/// What a frame changes in the position besides its length.
enum Effect {
    Info(String),
    /// A file's name and the SHA-256 of its bytes.
    File(String, String),
    Put {
        put: Put,
        table: String,
        key: Key,
        new: bool,
    },
    Removed(Vec<String>),
}

impl Pass<'_> {
    fn full(&self) -> bool {
        self.used >= self.budget
    }

    /// Add a frame. While a frame is only partly in the stream, everything else waits: the
    /// writer can go on only from that very frame.
    fn push(&mut self, kind: Kind, payload: Vec<u8>, effect: Effect) {
        if let Some(partial) = self.partial {
            let len = (frame::HEADER_LEN + payload.len()) as u64;
            if self.full()
                || len != partial.len
                || super::hash::digest_hex(&frame::encode(kind, &payload)) != partial.sha256
            {
                return;
            }
            self.budget = 0;
        }
        let Position::Journal {
            keys,
            count,
            info,
            since_snapshot,
            files,
        } = &mut self.after
        else {
            unreachable!("a journal pass starts at a journal position")
        };
        *since_snapshot += (frame::HEADER_LEN + payload.len()) as u64;
        let mut ids = IdChanges::default();
        match effect {
            Effect::Info(digest) => *info = Some(digest),
            Effect::File(name, hash) => {
                files.insert(name, hash);
            }
            Effect::Put {
                put,
                table,
                key,
                new,
            } => {
                *count += u64::from(new);
                let highest = keys.entry(table).or_insert_with(|| key.clone());
                if *highest < key {
                    *highest = key;
                }
                ids.put.push(put);
            }
            Effect::Removed(gone) => {
                *count = count.saturating_sub(gone.len() as u64);
                ids.removed = gone;
            }
        }
        self.used += payload.len() as u64;
        self.frames.push(Out {
            kind,
            payload,
            after: self.after.clone(),
            ids,
            snapshot: false,
        });
    }

    fn highest(&self, table: &str) -> Option<&Key> {
        match &self.after {
            Position::Journal { keys, .. } => keys.get(table),
            _ => None,
        }
    }
}

/// How far a table's comparison came.
enum Compared {
    /// To its end, or to the first step that isn't finished, whose key this is.
    Through(Option<Key>),
    /// To this key: the rest waits for the next pass.
    Until(Option<Key>),
}

/// The frames a pass sends, in order: `session_info` when it changed, then each table's new
/// and changed rows, the steps first, and last the removal of rows that are gone. A step's
/// files go before the step.
pub(crate) fn produce(input: Input<'_>) -> Result<Produced, SourceError> {
    use super::files::MissingFile;
    if !input.file.try_exists().map_err(busy)? {
        return match input.missing_file {
            MissingFile::RefuseMove => Err(SourceError::MoveFileMissing),
            // The stream keeps what it holds: a chat that lost its database is restored from
            // it.
            MissingFile::Allow if input.partial.is_none() => Ok(Produced {
                caught_up: true,
                ..Produced::default()
            }),
            _ => Err(busy("the chat's database is missing")),
        };
    }
    let reader = crate::host_db::open_readonly(input.file).map_err(busy)?;
    let schema = read(&reader, schema)?;
    let steps = schema
        .tables
        .iter()
        .position(|table| table.name == input.rules.steps())
        // The agent makes the database before its tables.
        .ok_or_else(|| busy("the chat's database has no steps yet"))?;
    let host = input.rules.facts().map_err(|why| match why {
        NoFacts::Later(why) => SourceError::Busy(why),
        NoFacts::Missing { code, message } => SourceError::Unsupported { code, message },
    })?;
    let info = Facts::new(&schema, host).encode();
    let start = match input.position {
        position @ Position::Journal { .. } => position.clone(),
        _ => Position::journal(),
    };
    let mut pass = Pass {
        partial: input.partial,
        frames: Vec::new(),
        used: 0,
        budget: input.budget.max(1),
        after: start,
    };
    let digest = super::hash::digest_hex(&info);
    if !matches!(&pass.after, Position::Journal { info: Some(sent), .. } if *sent == digest) {
        pass.push(Kind::SessionInfo, info, Effect::Info(digest));
    }
    let mut order: Vec<&Table> = vec![&schema.tables[steps]];
    order.extend(
        schema
            .tables
            .iter()
            .enumerate()
            .filter(|(at, _)| *at != steps)
            .map(|(_, table)| table),
    );
    let mut read_bytes = 0;
    let mut open_step = None;
    let resumed = input
        .scan
        .clone()
        .filter(|_| input.full_scan && input.partial.is_none())
        .and_then(|scan| {
            let at = order.iter().position(|table| table.name == scan.table)?;
            Some((at, scan.after))
        });
    let (mut at, mut from) = resumed.unwrap_or_default();
    // A comparison that goes on in a later table met the first open step in an earlier pass.
    if at > 0 {
        open_step = first_open(&reader, &input, order[0], &pass)?;
    }
    while at < order.len() {
        let table = order[at];
        match compare(
            &reader,
            &input,
            table,
            at == 0,
            from.take(),
            &mut pass,
            &mut read_bytes,
        )? {
            Compared::Through(open) => {
                if at == 0 {
                    open_step = open;
                }
                at += 1;
            }
            Compared::Until(after) => {
                return Ok(Produced {
                    progressed: true,
                    scan: (input.full_scan && input.partial.is_none()).then(|| Scan {
                        table: table.name.clone(),
                        after,
                    }),
                    frames: pass.frames,
                    caught_up: false,
                });
            }
        }
    }
    if let Some(partial) = input.partial {
        if pass.frames.is_empty() {
            return Err(super::files::partial_changed(partial.start));
        }
        return Ok(Produced {
            frames: pass.frames,
            ..Produced::default()
        });
    }
    remove(&reader, &input, &order, open_step.as_ref(), &mut pass)?;
    Ok(Produced {
        frames: pass.frames,
        caught_up: true,
        ..Produced::default()
    })
}

fn read<T>(
    reader: &crate::host_db::Reader,
    op: impl FnOnce(&Connection) -> Result<T, SourceError>,
) -> Result<T, SourceError> {
    reader.read(|conn| Ok(op(conn))).map_err(busy)?
}

/// The first unfinished step after the newest one the stream holds, for a pass that doesn't
/// compare the steps itself.
fn first_open(
    reader: &crate::host_db::Reader,
    input: &Input<'_>,
    table: &Table,
    pass: &Pass<'_>,
) -> Result<Option<Key>, SourceError> {
    let mut after = match pass.highest(&table.name).cloned() {
        Some(highest) => read(reader, |conn| recent(conn, table, &highest))?,
        None => None,
    };
    loop {
        let rows = read(reader, |conn| page(conn, table, after.as_ref()))?;
        let Some(last) = rows.last().map(|row| row.key.clone()) else {
            return Ok(None);
        };
        for mut row in rows {
            if input.rules.stand(&mut row).map_err(step_read_error)? == Stand::Open {
                return Ok(Some(row.key));
            }
        }
        after = Some(last);
    }
}

fn compare(
    reader: &crate::host_db::Reader,
    input: &Input<'_>,
    table: &Table,
    steps: bool,
    from: Option<Key>,
    pass: &mut Pass<'_>,
    read_bytes: &mut u64,
) -> Result<Compared, SourceError> {
    let mut after = match (from, input.full_scan, pass.highest(&table.name).cloned()) {
        (Some(from), _, _) => Some(from),
        (None, false, Some(highest)) => read(reader, |conn| recent(conn, table, &highest))?,
        (None, _, _) => None,
    };
    loop {
        let paused = input.partial.is_none() && input.full_scan && *read_bytes >= SCAN_BYTES;
        if pass.full() || paused {
            return Ok(Compared::Until(after));
        }
        let rows = read(reader, |conn| page(conn, table, after.as_ref()))?;
        if rows.is_empty() {
            return Ok(Compared::Through(None));
        }
        *read_bytes += rows.iter().map(|row| row.size() as u64).sum::<u64>();
        let ids: Vec<String> = rows
            .iter()
            .map(|row| record_id(&table.name, &row.key))
            .collect();
        let named: Vec<&str> = ids.iter().map(String::as_str).collect();
        let held = input.held.digests(&named).map_err(busy)?;
        for (mut row, id) in rows.into_iter().zip(ids) {
            if pass.full() {
                return Ok(Compared::Until(after));
            }
            let known = held.get(&id);
            let mut stand = Stand::Finished;
            if steps {
                stand = input.rules.stand(&mut row).map_err(step_read_error)?;
            } else if let Some(short) = input.rules.shorten(&table.name, &row) {
                let whole = std::mem::replace(&mut row, short);
                // Builds before `shorten` sent such a row whole. The stream then holds it, as a
                // chat that comes from such a computer does. And when a restart cut the frame,
                // only the same bytes finish it.
                if input.partial.is_some() {
                    put(table, &whole, &id, known, |_| Ok(()), pass)?;
                }
                if let Some(known) = known {
                    if *known != digest(table, &row, &id)? && *known == digest(table, &whole, &id)?
                    {
                        after = Some(row.key);
                        continue;
                    }
                }
            }
            if stand == Stand::Open {
                return Ok(Compared::Through(Some(row.key)));
            }
            after = Some(row.key.clone());
            // Taking a step's content away is no edit of it: the stream keeps the step as it
            // has it.
            if known.is_some() && stand == Stand::Emptied {
                continue;
            }
            let files_first = |pass: &mut Pass<'_>| match steps {
                true => files(input.rules, &row, pass),
                false => Ok(()),
            };
            put(table, &row, &id, known, files_first, pass)?;
        }
    }
}

/// The digest that the stream holds `row` by.
fn digest(table: &Table, row: &Row, id: &str) -> Result<String, SourceError> {
    Ok(super::hash::digest_hex(&row.encode(&table.name, id)?))
}

/// Add `row` when the stream, which holds it by the digest `known`, doesn't hold it like this.
/// `before` adds what goes before it.
fn put(
    table: &Table,
    row: &Row,
    id: &str,
    known: Option<&String>,
    before: impl FnOnce(&mut Pass<'_>) -> Result<(), SourceError>,
    pass: &mut Pass<'_>,
) -> Result<(), SourceError> {
    let payload = row.encode(&table.name, id)?;
    let digest = super::hash::digest_hex(&payload);
    if known == Some(&digest) {
        return Ok(());
    }
    before(pass)?;
    let effect = Effect::Put {
        put: Put {
            id: id.to_owned(),
            bytes: payload.len() as u64,
            digest,
        },
        table: table.name.clone(),
        key: row.key.clone(),
        new: known.is_none(),
    };
    pass.push(Kind::RecordPut, payload, effect);
    Ok(())
}

fn step_read_error(error: std::io::Error) -> SourceError {
    match error.kind() {
        std::io::ErrorKind::InvalidData => unsupported(error.to_string()),
        _ => busy(error),
    }
}

/// Send the files of the step in `row` that the stream doesn't hold.
fn files(rules: &dyn JournalRules, row: &Row, pass: &mut Pass<'_>) -> Result<(), SourceError> {
    let files = rules.files(row).map_err(step_read_error)?;
    for file in files {
        let bytes = match read_file(&file.path) {
            Ok(Some(bytes)) => bytes,
            // The step names a file that is gone. Its line stays as the agent wrote it.
            Ok(None) => continue,
            Err(error) => return Err(busy(error)),
        };
        let hash = super::hash::digest_hex(&bytes);
        // A step written anew can have another picture under the same name.
        if matches!(&pass.after, Position::Journal { files, .. } if files.get(&file.name) == Some(&hash))
        {
            continue;
        }
        let payload = serde_json::to_vec(&json!({
            "hash": hash,
            "mime": file.mime,
            "name": file.name,
            "bytes": STANDARD.encode(&bytes),
        }))
        .expect("a blob frame encodes");
        pass.push(Kind::Blob, payload, Effect::File(file.name, hash));
    }
    Ok(())
}

/// The largest file a blob frame takes. Its text is a third longer, and a receiver refuses
/// a frame over 256 MiB.
const MAX_FILE: u64 = 128 * 1024 * 1024;

fn read_file(path: &Path) -> std::io::Result<Option<Vec<u8>>> {
    use std::io::Read;
    let file = match crate::private_fs::open_regular(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut bytes = Vec::new();
    file.take(MAX_FILE + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_FILE {
        return Err(std::io::Error::other("a step's file exceeds 128 MiB"));
    }
    Ok(Some(bytes))
}

/// Remove the records whose rows are gone: always those after a table's newest row, which is
/// what an undo cuts, and with `check_removals` any other. A step that is being written
/// again counts as gone until it is finished.
fn remove(
    reader: &crate::host_db::Reader,
    input: &Input<'_>,
    tables: &[&Table],
    open_step: Option<&Key>,
    pass: &mut Pass<'_>,
) -> Result<(), SourceError> {
    let mut last = BTreeMap::new();
    let mut shrank = false;
    for (at, table) in tables.iter().enumerate() {
        let before = open_step.filter(|_| at == 0);
        let newest = read(reader, |conn| newest(conn, table, before))?;
        shrank |= pass.highest(&table.name) > newest.as_ref();
        last.insert(table.name.as_str(), (*table, before, newest));
    }
    let Position::Journal { keys, .. } = &pass.after else {
        unreachable!("a journal pass keeps a journal position")
    };
    shrank |= keys.keys().any(|table| !last.contains_key(table.as_str()));
    if !shrank && !input.check_removals {
        return Ok(());
    }
    let mut after = String::new();
    loop {
        let ids = input.held.after(&after, PAGE_IDS).map_err(busy)?;
        let Some(end) = ids.last().cloned() else {
            break;
        };
        let mut wanted: BTreeMap<&str, Vec<Key>> = BTreeMap::new();
        let mut gone = Vec::new();
        for id in &ids {
            let (table, key) = id.split_once('/').unwrap_or((id, ""));
            match last.get(table) {
                Some((_, before, newest)) => {
                    let key = Key::named(key, newest.as_ref());
                    if newest.as_ref().is_none_or(|newest| key > *newest)
                        || before.is_some_and(|before| key >= *before)
                    {
                        gone.push(id.clone());
                    } else if input.check_removals {
                        wanted.entry(table).or_default().push(key);
                    }
                }
                None => gone.push(id.clone()),
            }
        }
        for (table, keys) in wanted {
            let (declared, _, _) = last[table];
            let found = read(reader, |conn| present(conn, declared, &keys))?;
            let mut found = found.into_iter().peekable();
            for key in keys {
                if found.peek() == Some(&key) {
                    found.next();
                } else {
                    gone.push(record_id(table, &key));
                }
            }
        }
        if !gone.is_empty() {
            let payload = serde_json::to_vec(&json!({ "ids": gone })).expect("a removal encodes");
            pass.push(Kind::RecordRemove, payload, Effect::Removed(gone));
        }
        after = end;
    }
    // The tables may end earlier now. The last frame carries that, or the next pass finds it
    // again without cost.
    if let Position::Journal { keys, .. } = &mut pass.after {
        keys.retain(|table, _| {
            last.get(table.as_str())
                .is_some_and(|(_, _, newest)| newest.is_some())
        });
        for (table, (_, _, newest)) in &last {
            if let (Some(highest), Some(newest)) = (keys.get_mut(*table), newest) {
                if &*highest > newest {
                    *highest = newest.clone();
                }
            }
        }
        if let Some(frame) = pass.frames.last_mut() {
            frame.after = pass.after.clone();
        }
    }
    Ok(())
}
