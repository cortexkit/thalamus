//! Move-local indexes which do not need to be held with the native transcript bodies.

use super::{
    mapping::Source,
    result_cuts::CarriedCut,
    transcript::{MoveRow, Position},
};
use crate::runner::store::{
    kept_calls::{self, KeptCall},
    moved_messages::MovedMessage,
};
use crate::runner_snapshot::display::Delivery;
use crate::sqlite_integer::{optional_sql_i64, read_optional_u64, read_u64, sql_i64};
use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde::{ser::SerializeSeq, Serialize, Serializer};
use std::{
    collections::BTreeMap,
    io::{self, Write},
    path::Path,
    time::Instant,
};

const LIST_ROWS: &str = "FROM moves WHERE source_entry IS NOT NULL OR entry IS NOT NULL";
/// Counted results written to the destination per store write.
const CUT_PAGE: usize = 128;
/// The kind under which the spool keeps the run of a source message.
const RUN: &str = "run";

pub struct Spool {
    db: Connection,
    temporary: Option<tempfile::NamedTempFile>,
    deadline: Option<Instant>,
}

fn io_error(error: rusqlite::Error) -> io::Error {
    io::Error::other(error)
}

fn guard_temp_cleanup(file: &mut tempfile::NamedTempFile) {
    match crate::private_fs::regular_file_at(file.path()) {
        Ok(true) => (),
        Ok(false) => file.disable_cleanup(true),
        Err(error) => {
            tracing::warn!(path = %file.path().display(), %error, "could not remove private move spool");
            file.disable_cleanup(true);
        }
    }
}

impl Drop for Spool {
    fn drop(&mut self) {
        if let Some(file) = &mut self.temporary {
            guard_temp_cleanup(file);
        }
    }
}

#[cfg(all(test, unix))]
#[test]
fn dropping_a_move_spool_does_not_unlink_through_a_replaced_parent() {
    use std::{fs, os::unix::fs::symlink};

    let root = crate::tests::module_data_dir();
    let folder = root.path().join("staging");
    let outside = root.path().join("outside");
    fs::create_dir(&folder).unwrap();
    fs::create_dir(&outside).unwrap();
    let spool = Spool::temporary(&folder).unwrap();
    let name = spool
        .temporary
        .as_ref()
        .unwrap()
        .path()
        .file_name()
        .unwrap();
    let foreign = outside.join(name);
    fs::write(&foreign, b"unrelated data").unwrap();
    fs::rename(&folder, root.path().join("original")).unwrap();
    symlink(&outside, &folder).unwrap();

    drop(spool);
    assert_eq!(
        fs::read(&foreign).expect("foreign spool was removed"),
        b"unrelated data"
    );
}

/// The JSON list of a message's sends in the form that a build from before `changed_by` reads.
fn sends_as_stored(sends: &str) -> rusqlite::Result<String> {
    let json = |error| rusqlite::Error::ToSqlConversionFailure(Box::new(error));
    let sends: Vec<Delivery> = serde_json::from_str(sends).map_err(json)?;
    serde_json::to_string(&Delivery::stored(sends).0).map_err(json)
}

impl Spool {
    fn open(path: &Path, write: bool) -> io::Result<Connection> {
        let access = if write {
            OpenFlags::SQLITE_OPEN_READ_WRITE
        } else {
            OpenFlags::SQLITE_OPEN_READ_ONLY
        };
        let db = Connection::open_with_flags(path, access | OpenFlags::SQLITE_OPEN_NOFOLLOW)
            .map_err(io_error)?;
        if write {
            cortexkit_store::prepare_sqlite_connection(&db).map_err(io::Error::other)?;
        }
        Ok(db)
    }

    fn initialize(db: Connection) -> io::Result<Self> {
        db.execute_batch("PRAGMA journal_mode=OFF; PRAGMA temp_store=FILE; PRAGMA cache_size=-2048;
            CREATE TABLE moves(seq INTEGER PRIMARY KEY, source_entry INTEGER, entry INTEGER, mid TEXT NOT NULL,
                source_mid TEXT, merged_into INTEGER, added INTEGER NOT NULL);
            CREATE UNIQUE INDEX move_ordinal ON moves(entry) WHERE entry IS NOT NULL;
            CREATE INDEX move_source ON moves(source_mid) WHERE source_mid IS NOT NULL;
            CREATE TABLE repeats(hash TEXT PRIMARY KEY, count INTEGER NOT NULL) WITHOUT ROWID;
            CREATE TABLE prefix(seq INTEGER PRIMARY KEY, hash TEXT NOT NULL);
            CREATE TABLE tail(singleton INTEGER PRIMARY KEY CHECK(singleton=1), floor INTEGER NOT NULL, newest TEXT NOT NULL);
            CREATE TABLE facts(seq INTEGER PRIMARY KEY, kind TEXT NOT NULL, source TEXT NOT NULL, value TEXT NOT NULL, element INTEGER NOT NULL);
            CREATE INDEX fact_source ON facts(kind,source,seq);
             CREATE TABLE deferred(seq INTEGER PRIMARY KEY, source_entry INTEGER, mid TEXT NOT NULL, merged INTEGER NOT NULL);
            CREATE TABLE result_cuts(call_key TEXT PRIMARY KEY, result_mid TEXT, result_part TEXT,
                lines INTEGER NOT NULL, bytes INTEGER NOT NULL,
                CHECK((result_mid IS NULL) = (result_part IS NULL))) WITHOUT ROWID;
            CREATE TABLE beside(seq INTEGER PRIMARY KEY, mid TEXT NOT NULL, written_at INTEGER NOT NULL, facts TEXT);
            BEGIN;").map_err(io_error)?;
        Ok(Self {
            db,
            temporary: None,
            deadline: None,
        })
    }

    pub fn create(path: &Path, deadline: Instant) -> io::Result<Self> {
        drop(crate::private_fs::create_file(path)?);
        let mut spool = Self::initialize(Self::open(path, true)?)?;
        spool.deadline = Some(deadline);
        Ok(spool)
    }

    pub fn read(path: &Path) -> io::Result<Self> {
        Ok(Self {
            db: Self::open(path, false)?,
            temporary: None,
            deadline: None,
        })
    }

    pub fn temporary(folder: &Path) -> io::Result<Self> {
        if !crate::private_fs::directory_chain(folder)? {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("{} is missing", folder.display()),
            ));
        }
        let mut file = crate::private_fs::temp_file_in(folder)?;
        match Self::open(file.path(), true).and_then(Self::initialize) {
            Ok(mut spool) => {
                spool.temporary = Some(file);
                Ok(spool)
            }
            Err(error) => {
                guard_temp_cleanup(&mut file);
                Err(error)
            }
        }
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn memory() -> Self {
        Self::initialize(Connection::open_in_memory().unwrap()).unwrap()
    }

    fn check_deadline(&self) -> io::Result<()> {
        if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(io::Error::other(
                "translation exceeded the staging time budget",
            ));
        }
        Ok(())
    }

    pub fn record(&self, row: MoveRow) -> io::Result<()> {
        self.db.execute("INSERT INTO moves(source_entry,entry,mid,source_mid,merged_into,added) VALUES (?,?,?,?,?,?)",
            params![optional_sql_i64(row.source_entry).map_err(io_error)?, optional_sql_i64(row.entry).map_err(io_error)?, row.mid, row.source_mid, optional_sql_i64(row.merged_into).map_err(io_error)?, row.added]).map_err(io_error)?;
        Ok(())
    }

    /// Keep that the destination result under call key `key` (and, for a destination whose
    /// display finds a result by where it is stored, message and part `at`) carries the
    /// counts `cut`. One call key names one result: a second is refused, not merged.
    pub fn record_cut(
        &self,
        key: &str,
        at: Option<(&str, &str)>,
        cut: ResultCut,
    ) -> io::Result<()> {
        let inserted = self
            .db
            .prepare_cached(
                "INSERT INTO result_cuts(call_key,result_mid,result_part,lines,bytes)
                 VALUES (?1,?2,?3,?4,?5) ON CONFLICT(call_key) DO NOTHING",
            )
            .map_err(io_error)?
            .execute(params![
                key,
                at.map(|(mid, _)| mid),
                at.map(|(_, part)| part),
                sql_i64(cut.lines_omitted as u64).map_err(io_error)?,
                sql_i64(cut.bytes_omitted as u64).map_err(io_error)?
            ])
            .map_err(io_error)?;
        if inserted != 1 {
            return Err(io::Error::other(format!(
                "two moved tool results would carry cut counts under call {key}"
            )));
        }
        Ok(())
    }

    /// The destination results this move carries cut counts to, in call key order, as
    /// `(call key, message, part, lines omitted, bytes omitted)`, at most `limit` after
    /// `after`. A spool staged before moves carried counts has none.
    fn cut_page(&self, after: Option<&str>, limit: usize) -> io::Result<Vec<CarriedCut>> {
        let carried: bool = self
            .db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='result_cuts')",
                [],
                |row| row.get(0),
            )
            .map_err(io_error)?;
        if !carried {
            return Ok(Vec::new());
        }
        // The page starts past `after` by the key's own index, so each page costs only
        // its rows.
        let mut statement = self
            .db
            .prepare_cached(
                "SELECT call_key,result_mid,result_part,lines,bytes FROM result_cuts
                 WHERE call_key>?1 ORDER BY call_key LIMIT ?2",
            )
            .map_err(io_error)?;
        let rows = statement
            .query_map(
                params![
                    after.unwrap_or(""),
                    sql_i64(limit as u64).map_err(io_error)?
                ],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        read_u64(row, 3)?,
                        read_u64(row, 4)?,
                    ))
                },
            )
            .map_err(io_error)?;
        rows.collect::<Result<_, _>>().map_err(io_error)
    }

    /// Every destination result this move carries cut counts to, as [`Self::cut_page`]
    /// names them.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn carried_cuts(&self) -> Vec<CarriedCut> {
        self.cut_page(None, usize::MAX >> 1).unwrap()
    }

    /// Write the counts this move carries into the destination's result table, one
    /// bounded write per page, calling `after_page` between pages. Writing them again
    /// changes nothing, so a retried publication repeats it safely.
    pub fn publish_result_cuts(
        &self,
        store: &crate::runner::store::Store,
        destination: &str,
        mut after_page: impl FnMut(),
    ) -> io::Result<()> {
        let mut after = None;
        loop {
            let page = self.cut_page(after.as_deref(), CUT_PAGE)?;
            let Some((last, ..)) = page.last() else {
                return Ok(());
            };
            after = Some(last.clone());
            store
                .write(destination, |tx| {
                    super::result_cuts::publish_page(tx, &page)
                })
                .map_err(io::Error::other)?;
            after_page();
        }
    }

    pub fn message_count(&self) -> io::Result<u64> {
        self.db
            .query_row(&format!("SELECT count(*) {LIST_ROWS}"), [], |row| {
                read_u64(row, 0)
            })
            .map_err(io_error)
    }

    pub(super) fn starts_with_added(&self) -> io::Result<bool> {
        self.db
            .query_row(
                &format!("SELECT source_entry IS NULL {LIST_ROWS} ORDER BY seq LIMIT 1"),
                [],
                |row| row.get::<_, bool>(0),
            )
            .optional()
            .map(|added| added.unwrap_or(false))
            .map_err(io_error)
    }

    pub fn defer(&self, source: Source, merged: bool) -> io::Result<()> {
        self.db
            .prepare_cached("INSERT INTO deferred(source_entry,mid,merged) VALUES (?,?,?)")
            .map_err(io_error)?
            .execute(params![
                optional_sql_i64(source.ordinal).map_err(io_error)?,
                source.mid,
                merged
            ])
            .map_err(io_error)?;
        Ok(())
    }

    pub fn flush_deferred(&self, ordinal: Option<u64>) -> io::Result<()> {
        self.db
            .prepare_cached(
                "INSERT INTO moves(source_entry,mid,source_mid,merged_into,added)
            SELECT source_entry,mid,mid,CASE WHEN merged THEN ?1 END,0 FROM deferred ORDER BY seq",
            )
            .map_err(io_error)?
            .execute([optional_sql_i64(ordinal).map_err(io_error)?])
            .map_err(io_error)?;
        self.db
            .execute("DELETE FROM deferred", [])
            .map_err(io_error)?;
        Ok(())
    }

    pub fn deferred_drops(&self, mut write: impl FnMut(&str) -> io::Result<()>) -> io::Result<()> {
        let mut statement = self
            .db
            .prepare_cached("SELECT mid FROM deferred WHERE NOT merged ORDER BY seq")
            .map_err(io_error)?;
        let mut rows = statement.query([]).map_err(io_error)?;
        while let Some(row) = rows.next().map_err(io_error)? {
            let mid: String = row.get(0).map_err(io_error)?;
            write(&mid)?;
        }
        Ok(())
    }

    /// Source messages carried by the export, including folded rows but not idle placeholders.
    pub fn carried_source_page(&self, after: i64) -> io::Result<Vec<(i64, String)>> {
        let mut statement = self
            .db
            .prepare_cached(
                "SELECT seq, source_mid FROM moves WHERE seq>?1 AND source_mid IS NOT NULL
                 AND (entry IS NOT NULL OR merged_into IS NOT NULL) ORDER BY seq LIMIT ?2",
            )
            .map_err(io_error)?;
        let limit = sql_i64(super::SOURCE_PAGE).map_err(io_error)?;
        let rows = statement
            .query_map(params![after, limit], |row| Ok((row.get(0)?, row.get(1)?)))
            .map_err(io_error)?;
        rows.collect::<Result<_, _>>().map_err(io_error)
    }

    pub fn write_source_map(
        &self,
        mut out: impl Write,
        source: &serde_json::Value,
        reply_method_enabled: bool,
        turn_end_stamps: bool,
    ) -> io::Result<()> {
        out.write_all(b"{\"source\":")?;
        serde_json::to_writer(&mut out, source)?;
        out.write_all(b",\"rows\":[")?;
        let mut statement = self
            .db
            .prepare(
                "SELECT row.source_entry, row.source_mid, row.entry, row.mid, carrier.mid, fact.value, stamp.value
              FROM moves AS row LEFT JOIN moves AS carrier ON carrier.entry=row.merged_into
              LEFT JOIN facts AS fact ON ?1 AND fact.kind='reply_method'
                AND fact.source=row.source_mid AND row.entry IS NOT NULL AND row.merged_into IS NULL
              LEFT JOIN facts AS stamp ON ?2 AND stamp.kind='turn_end_word'
                AND stamp.source=row.source_mid AND row.entry IS NOT NULL AND row.merged_into IS NULL
              WHERE row.source_entry IS NOT NULL ORDER BY row.seq",
            )
            .map_err(io_error)?;
        let mut rows = statement
            .query([reply_method_enabled, turn_end_stamps])
            .map_err(io_error)?;
        let mut first = true;
        while let Some(row) = rows.next().map_err(io_error)? {
            self.check_deadline()?;
            let source_entry = read_u64(row, 0).map_err(io_error)?;
            let source_mid: String = row.get(1).map_err(io_error)?;
            let entry = read_optional_u64(row, 2).map_err(io_error)?;
            let mid: String = row.get(3).map_err(io_error)?;
            let merged_into: Option<String> = row.get(4).map_err(io_error)?;
            let reply_method = row
                .get::<_, Option<String>>(5)
                .map_err(io_error)?
                .map(|value| serde_json::from_str::<String>(&value))
                .transpose()?
                .as_deref()
                .and_then(crate::runner::reply_method::known);
            let dropped;
            let id = if entry.is_some() {
                Some(mid.as_str())
            } else if merged_into.is_none() {
                dropped = super::broca::dropped_id(&source_mid);
                Some(dropped.as_str())
            } else {
                None
            };
            if !std::mem::replace(&mut first, false) {
                out.write_all(b",")?;
            }
            serde_json::to_writer(
                &mut out,
                &super::broca::MapRow {
                    id,
                    source_mid: &source_mid,
                    source_entry,
                    merged_into: merged_into.as_deref(),
                    reply_method,
                    turn_end_word: row
                        .get::<_, Option<String>>(6)
                        .map_err(io_error)?
                        .as_deref()
                        .and_then(crate::runner_snapshot::display::decode_stamp),
                },
            )?;
        }
        out.write_all(b"]}")?;
        out.flush()
    }

    pub fn identify(&self, hash: &str) -> io::Result<String> {
        let count = self.db.query_row("INSERT INTO repeats VALUES (?1,0) ON CONFLICT(hash) DO UPDATE SET count=count+1 RETURNING count",
            [hash], |row| read_u64(row, 0)).map_err(io_error)?;
        Ok(if count == 0 {
            hash.to_owned()
        } else {
            format!("{hash}.{count}")
        })
    }

    pub fn push_hash(&self, hash: &str) -> io::Result<()> {
        self.db
            .execute("INSERT INTO prefix(hash) VALUES (?)", [hash])
            .map_err(io_error)?;
        Ok(())
    }

    /// Start a new request record: the next one names the entries after these.
    pub(super) fn clear_hashes(&self) -> io::Result<()> {
        self.db
            .execute("DELETE FROM prefix", [])
            .map(drop)
            .map_err(io_error)
    }

    pub fn finish(&self, floor: u64, newest: &Option<Position>) -> io::Result<()> {
        self.db
            .execute(
                "INSERT INTO tail VALUES (1,?1,?2)",
                params![
                    sql_i64(floor).map_err(io_error)?,
                    serde_json::to_string(newest)?
                ],
            )
            .map_err(io_error)?;
        self.db.execute_batch("COMMIT;").map_err(io_error)
    }

    pub fn matches(&self, ready: &super::Ready) -> io::Result<bool> {
        let (floor, newest): (u64, String) = self
            .db
            .query_row("SELECT floor,newest FROM tail", [], |r| {
                Ok((read_u64(r, 0)?, r.get(1)?))
            })
            .map_err(io_error)?;
        let newest = serde_json::from_str::<Option<Position>>(&newest)?;
        if let Some(after) = &ready.after_border {
            let held: bool = self
                .db
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM moves WHERE mid=?1 AND entry IS NOT NULL)",
                    [&ready.cut],
                    |row| row.get(0),
                )
                .map_err(io_error)?;
            return Ok(floor == ready.tag_floor
                && newest.as_ref() == Some(&ready.tail)
                && if after.marker.is_some() {
                    held
                } else {
                    ready.cut == after.border.mid
                });
        }
        let Some(cut) = ready.tail.ordinal.checked_sub(1) else {
            return Ok(false);
        };
        let at: Option<String> = self
            .db
            .query_row(
                "SELECT mid FROM moves WHERE entry=?1",
                [sql_i64(cut).map_err(io_error)?],
                |r| r.get(0),
            )
            .optional()
            .map_err(io_error)?;
        Ok(floor == ready.tag_floor
            && newest.as_ref() == Some(&ready.tail)
            && at.as_deref() == Some(ready.cut.as_str()))
    }

    pub fn collect_facts(
        &self,
        tx: &Connection,
        reference: &str,
        reply_method_enabled: bool,
        turn_end_stamps: bool,
    ) -> rusqlite::Result<()> {
        self.db.execute_batch("BEGIN")?;
        crate::runner_snapshot::display::visit_translation(
            tx,
            reference,
            reply_method_enabled,
            turn_end_stamps,
            |kind, id, value, replace, element| {
                self.check_deadline()
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                if value.len() > crate::runner_snapshot::display::FACT_BYTES {
                    return Err(rusqlite::Error::ToSqlConversionFailure(Box::new(
                        io::Error::other("display fact exceeds the move byte limit"),
                    )));
                }
                if replace {
                    self.db
                        .prepare_cached("DELETE FROM facts WHERE kind=?1 AND source=?2")?
                        .execute(params![kind, id])?;
                }
                self.db
                    .prepare_cached(
                        "INSERT INTO facts(kind,source,value,element) VALUES (?,?,?,?)",
                    )?
                    .execute(params![kind, id, value, element])?;
                Ok(())
            },
        )?;
        self.db.execute_batch("COMMIT")
    }

    /// The run that each of the source's messages on line `lineage` belongs to. A message that an
    /// earlier change of harness brought with its facts beside it has its run there, as a read
    /// serves it.
    ///
    /// The runs go into the rows of the session that takes the messages in
    /// ([`Self::runs`]), not into its display facts. So a build that reads only display facts
    /// passes these over.
    pub(super) fn collect_runs(
        &self,
        tx: &Connection,
        reference: &str,
        lineage: &str,
    ) -> rusqlite::Result<()> {
        self.db.execute_batch("BEGIN")?;
        let mut insert = self
            .db
            .prepare_cached("INSERT INTO facts(kind,source,value,element) VALUES (?1,?2,?3,0)")?;
        let mut query = tx.prepare(
            "SELECT e.mid, CASE WHEN m.beside IS NULL THEN e.run_id
                           ELSE json_extract(m.beside,'$.facts.run.run_id') END
             FROM harness_runner_entry e LEFT JOIN harness_runner_moved_message m
               ON m.session_ref=e.session_ref AND m.mid=e.mid
             WHERE e.session_ref=?1 AND e.lineage=?2 ORDER BY e.ordinal",
        )?;
        let mut rows = query.query([reference, lineage])?;
        while let Some(row) = rows.next()? {
            self.check_deadline()
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            if let Some(run) = row.get::<_, Option<String>>(1)? {
                insert.execute(params![RUN, row.get::<_, String>(0)?, run])?;
            }
        }
        self.db.execute_batch("COMMIT")
    }

    /// The run of each destination message that has one, in the destination's order: the run
    /// of the source message it was made from.
    ///
    /// Where several source messages became one, the message whose id the row took decides, and
    /// where that one has no run, the first of the others that has. A row that names no
    /// source message, such as the results of a reply's calls, belongs to the row before it. So
    /// the newest row of a run here is made from the end of that run there, and a read marks it as
    /// the run's final one.
    pub fn runs(&self) -> io::Result<Vec<(String, String)>> {
        struct Row {
            mid: String,
            added: bool,
            run: Option<String>,
        }
        let mut statement = self
            .db
            .prepare(
                "SELECT row.entry, row.merged_into, row.mid, row.source_mid IS NULL, fact.value
                 FROM moves AS row LEFT JOIN facts AS fact
                   ON fact.kind=?1 AND fact.source=row.source_mid
                 WHERE row.entry IS NOT NULL OR row.merged_into IS NOT NULL ORDER BY row.seq",
            )
            .map_err(io_error)?;
        let mut found = statement.query([RUN]).map_err(io_error)?;
        let mut rows = BTreeMap::<u64, Row>::new();
        let mut merged = BTreeMap::<u64, String>::new();
        while let Some(row) = found.next().map_err(io_error)? {
            let run: Option<String> = row.get(4).map_err(io_error)?;
            if let Some(entry) = read_optional_u64(row, 0).map_err(io_error)? {
                let row = Row {
                    mid: row.get(2).map_err(io_error)?,
                    added: row.get(3).map_err(io_error)?,
                    run,
                };
                rows.insert(entry, row);
            } else if let (Some(into), Some(run)) =
                (read_optional_u64(row, 1).map_err(io_error)?, run)
            {
                merged.entry(into).or_insert(run);
            }
        }
        let mut runs = Vec::new();
        let mut before: Option<String> = None;
        for (entry, row) in rows {
            let own = row.run.or_else(|| merged.remove(&entry));
            before = if row.added { own.or(before) } else { own };
            if let Some(run) = &before {
                runs.push((row.mid, run.clone()));
            }
        }
        Ok(runs)
    }

    /// The sends that wrote the source messages `moved`. Reading those of the chat's closed
    /// messages too would make a move slower with every message the chat ever had.
    pub(super) fn collect_sends_of(
        &self,
        tx: &Connection,
        reference: &str,
        moved: &[String],
    ) -> rusqlite::Result<()> {
        self.db.execute_batch("BEGIN")?;
        let mut insert = self.db.prepare_cached(
            "INSERT INTO facts(kind,source,value,element) VALUES ('message',?1,?2,?3)",
        )?;
        crate::runner_snapshot::display::visit_moved(
            tx,
            reference,
            moved.iter().map(String::as_str),
            |mid, value, element| {
                self.check_deadline()
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                insert.execute(params![mid, value, element])?;
                Ok(())
            },
        )?;
        self.db.execute_batch("COMMIT")
    }

    /// Keep what the source serves for `calls`, the calls of its message `mid`. The destination's
    /// reply made from that message gets them ([`Self::publish_display`]).
    pub(super) fn keep_calls(&self, mid: &str, calls: &[KeptCall]) -> io::Result<()> {
        if calls.is_empty() {
            return Ok(());
        }
        self.check_deadline()?;
        let value = serde_json::to_string(calls)?;
        if value.len() > crate::runner_snapshot::display::FACT_BYTES {
            return Err(io::Error::other(
                "the facts of a message's calls exceed the move byte limit",
            ));
        }
        self.db
            .prepare_cached("INSERT INTO facts(kind,source,value,element) VALUES (?1,?2,?3,0)")
            .and_then(|mut insert| insert.execute(params![kept_calls::KIND, mid, value]))
            .map(drop)
            .map_err(io_error)
    }

    /// The sends that wrote source message `mid`, in their order.
    pub(super) fn deliveries(&self, mid: &str) -> io::Result<Vec<Delivery>> {
        let mut statement = self
            .db
            .prepare_cached(
                "SELECT value,element FROM facts WHERE kind='message' AND source=?1 ORDER BY seq",
            )
            .map_err(io_error)?;
        let mut rows = statement.query([mid]).map_err(io_error)?;
        let mut sends = Vec::new();
        while let Some(row) = rows.next().map_err(io_error)? {
            let value: String = row.get(0).map_err(io_error)?;
            if row.get(1).map_err(io_error)? {
                sends.push(serde_json::from_str(&value)?);
            } else {
                sends.extend(serde_json::from_str::<Vec<Delivery>>(&value)?);
            }
        }
        Ok(sends)
    }

    /// Give one row of a message that became several the marks `sends`. `row` is a further
    /// row's id: facts reach a row through the source id beside it, and the message's own id
    /// stands beside its first row alone, so a further row stands beside its own.
    pub(super) fn set_deliveries(
        &self,
        mid: &str,
        row: Option<&str>,
        sends: &[Delivery],
    ) -> io::Result<()> {
        if let Some(row) = row {
            self.db
                .execute(
                    "UPDATE moves SET source_mid=?1 WHERE mid=?1 AND entry IS NOT NULL",
                    [row],
                )
                .map_err(io_error)?;
        }
        let id = row.unwrap_or(mid);
        self.db
            .execute("DELETE FROM facts WHERE kind='message' AND source=?1", [id])
            .map_err(io_error)?;
        self.db
            .execute(
                "INSERT INTO facts(kind,source,value,element) VALUES ('message',?1,?2,0)",
                params![id, serde_json::to_string(sends)?],
            )
            .map_err(io_error)?;
        Ok(())
    }

    /// Keep what stands beside each destination message, in order.
    pub(super) fn keep_beside(&self, messages: &[MovedMessage]) -> io::Result<()> {
        self.db.execute_batch("BEGIN").map_err(io_error)?;
        let mut insert = self
            .db
            .prepare_cached("INSERT INTO beside(mid,written_at,facts) VALUES (?1,?2,?3)")
            .map_err(io_error)?;
        for message in messages {
            let facts = message.beside.as_ref().map(serde_json::to_string);
            let at = sql_i64(message.written_at).map_err(io_error)?;
            insert
                .execute(params![message.mid, at, facts.transpose()?])
                .map_err(io_error)?;
        }
        self.db.execute_batch("COMMIT").map_err(io_error)
    }

    /// What [`Self::keep_beside`] kept.
    pub fn beside(&self) -> io::Result<Vec<MovedMessage>> {
        let mut statement = self
            .db
            .prepare("SELECT mid,written_at,facts FROM beside ORDER BY seq")
            .map_err(io_error)?;
        let mut rows = statement.query([]).map_err(io_error)?;
        let mut messages = Vec::new();
        while let Some(row) = rows.next().map_err(io_error)? {
            let facts: Option<String> = row.get(2).map_err(io_error)?;
            messages.push(MovedMessage {
                mid: row.get(0).map_err(io_error)?,
                written_at: read_u64(row, 1).map_err(io_error)?,
                beside: facts.map(|text| serde_json::from_str(&text)).transpose()?,
            });
        }
        Ok(messages)
    }

    /// The sends each destination message will have been written by, as
    /// [`Self::publish_display`] stores them.
    pub(super) fn message_facts(&self) -> io::Result<BTreeMap<String, Vec<Delivery>>> {
        let mut facts = BTreeMap::new();
        self.display_pages(|page| {
            for row in page.iter().filter(|row| row.kind == "message") {
                facts.insert(row.id.clone(), serde_json::from_str(&row.value)?);
            }
            Ok(())
        })?;
        Ok(facts)
    }

    pub fn collect_reply_methods(&self, tx: &Connection, reference: &str) -> rusqlite::Result<()> {
        self.db.execute_batch("BEGIN")?;
        let mut insert = self.db.prepare_cached(
            "INSERT INTO facts(kind,source,value,element) VALUES ('reply_method',?1,?2,0)",
        )?;
        use crate::runner_snapshot::display::{encode_method, visit_reply_methods};

        visit_reply_methods(tx, reference, |mid, method| {
            self.check_deadline()
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            insert.execute(params![mid, encode_method(method)?])?;
            Ok(())
        })?;
        self.db.execute_batch("COMMIT")
    }

    pub fn collect_turn_end_words(&self, tx: &Connection, reference: &str) -> rusqlite::Result<()> {
        use crate::runner_snapshot::display::{encode_stamp, visit_turn_end_words};
        self.db.execute_batch("BEGIN")?;
        let mut insert = self.db.prepare_cached(
            "INSERT INTO facts(kind,source,value,element) VALUES ('turn_end_word',?1,?2,0)",
        )?;
        visit_turn_end_words(tx, reference, |mid, word| {
            self.check_deadline()
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            insert.execute(params![mid, encode_stamp(word)?])?;
            Ok(())
        })?;
        self.db.execute_batch("COMMIT")
    }

    pub fn publish_display(
        &self,
        store: &crate::runner::store::Store,
        destination: &str,
        mut after_page: impl FnMut(),
    ) -> io::Result<()> {
        self.display_pages(|page| {
            store
                .write(destination, |tx| {
                    let mut insert = tx.tx.prepare_cached(
                        "INSERT INTO harness_runner_imported_display VALUES (?1,?2,?3,?4)
                    ON CONFLICT(session_ref,kind,id) DO UPDATE SET facts=excluded.facts",
                    )?;
                    for row in page {
                        // Who changed a message stands beside its row ([`Self::keep_beside`]).
                        let value = match row.kind == "message" {
                            true => &sends_as_stored(&row.value)?,
                            false => &row.value,
                        };
                        insert.execute(params![destination, row.kind, row.id, value])?;
                    }
                    Ok(())
                })
                .map_err(io::Error::other)?;
            after_page();
            Ok(())
        })
    }

    fn display_pages(
        &self,
        mut write: impl FnMut(&[DisplayRow]) -> io::Result<()>,
    ) -> io::Result<()> {
        use crate::runner_snapshot::display::FACT_BYTES;
        let mut query = self
            .db
            .prepare(
                "SELECT f.kind, f.source, dest.mid, f.value, f.element FROM facts f
              LEFT JOIN moves src ON src.source_mid=f.source AND f.kind IN ('message','cut_calls','reply_method','turn_end_word','calls')
              LEFT JOIN moves dest ON dest.entry=CASE WHEN f.kind IN ('reply_method','turn_end_word','calls') THEN src.entry
                                                ELSE coalesce(src.entry,src.merged_into) END
            WHERE f.kind='rich_ui' OR dest.mid IS NOT NULL
            ORDER BY f.kind,coalesce(dest.mid,f.source),f.source,f.seq",
            )
            .map_err(io_error)?;
        let mut rows = query.query([]).map_err(io_error)?;
        let mut page = Vec::<DisplayRow>::new();
        let mut bytes = 0;
        let mut current: Option<DisplayRow> = None;
        let mut push = |row: DisplayRow| -> io::Result<()> {
            if page.len() == 128 || bytes + row.value.len() > FACT_BYTES {
                write(&page)?;
                page.clear();
                bytes = 0;
            }
            bytes += row.value.len();
            page.push(row);
            Ok(())
        };
        while let Some(row) = rows.next().map_err(io_error)? {
            let kind: String = row.get(0).map_err(io_error)?;
            let id = row
                .get::<_, Option<String>>(2)
                .map_err(io_error)?
                .map_or_else(|| row.get::<_, String>(1).map_err(io_error), Ok)?;
            let value: String = row.get(3).map_err(io_error)?;
            let element: bool = row.get(4).map_err(io_error)?;
            if current
                .as_ref()
                .is_some_and(|prior| prior.kind != kind || prior.id != id)
            {
                push(current.take().expect("a display row is pending").finish())?;
            }
            let group = current.get_or_insert_with(|| DisplayRow::new(kind, id));
            group.append(value, element)?;
        }
        if let Some(row) = current {
            push(row.finish())?;
        }
        if !page.is_empty() {
            write(&page)?;
        }
        Ok(())
    }
}

struct DisplayRow {
    kind: String,
    id: String,
    value: String,
}

impl DisplayRow {
    fn is_scalar(kind: &str) -> bool {
        matches!(
            kind,
            "rich_ui" | "reply_method" | "turn_end_word" | kept_calls::KIND
        )
    }

    fn new(kind: String, id: String) -> Self {
        let value = if Self::is_scalar(&kind) {
            String::new()
        } else {
            "[".into()
        };
        Self { kind, id, value }
    }

    fn append(&mut self, value: String, element: bool) -> io::Result<()> {
        let array = !Self::is_scalar(&self.kind);
        let incoming = if array && !element {
            value
                .trim()
                .strip_prefix('[')
                .and_then(|v| v.strip_suffix(']'))
                .map(str::trim)
                .ok_or_else(|| io::Error::other("imported move facts should be a JSON array"))?
        } else {
            &value
        };
        if incoming.is_empty() {
            return Ok(());
        }
        if self.value.len() + incoming.len() + usize::from(array) * 2
            > crate::runner_snapshot::display::FACT_BYTES
        {
            return Err(io::Error::other(
                "merged display facts exceed the move byte limit",
            ));
        }
        if array && self.value.len() > 1 {
            self.value.push(',');
        }
        self.value.push_str(incoming);
        Ok(())
    }

    fn finish(mut self) -> Self {
        if !Self::is_scalar(&self.kind) {
            self.value.push(']');
        }
        self
    }
}

pub(super) fn messages<S: Serializer>(spool: &Spool, serializer: S) -> Result<S::Ok, S::Error> {
    use serde::ser::Error as _;
    let mut statement = spool
        .db
        .prepare(&format!(
            "SELECT source_entry,entry,mid,source_mid,merged_into {LIST_ROWS} ORDER BY seq"
        ))
        .map_err(S::Error::custom)?;
    let mut rows = statement.query([]).map_err(S::Error::custom)?;
    let mut sequence = serializer.serialize_seq(None)?;
    while let Some(row) = rows.next().map_err(S::Error::custom)? {
        spool.check_deadline().map_err(S::Error::custom)?;
        let value = (|| -> rusqlite::Result<MoveRow> {
            let source_entry = read_optional_u64(row, 0)?;
            Ok(MoveRow {
                source_entry,
                entry: read_optional_u64(row, 1)?,
                mid: row.get(2)?,
                // The spool keeps the runner id for display facts, but the provider
                // can only name source messages that have compaction ordinals.
                source_mid: if source_entry.is_some() {
                    row.get(3)?
                } else {
                    None
                },
                merged_into: read_optional_u64(row, 4)?,
                added: source_entry.is_none(),
            })
        })()
        .map_err(S::Error::custom)?;
        sequence.serialize_element(&value)?;
    }
    sequence.end()
}

pub(super) struct Prefix<'a>(pub &'a Spool);

impl Serialize for Prefix<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::Error as _;
        let mut statement = self
            .0
            .db
            .prepare("SELECT hash FROM prefix ORDER BY seq")
            .map_err(S::Error::custom)?;
        let mut rows = statement.query([]).map_err(S::Error::custom)?;
        let mut sequence = serializer.serialize_seq(None)?;
        while let Some(row) = rows.next().map_err(S::Error::custom)? {
            self.0.check_deadline().map_err(S::Error::custom)?;
            let hash: String = row.get(0).map_err(S::Error::custom)?;
            sequence.serialize_element(&hash)?;
        }
        sequence.end()
    }
}
