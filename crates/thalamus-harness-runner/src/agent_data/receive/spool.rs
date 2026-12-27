//! Private, disposable native data derived from a verified cut.
use super::{stage, ErrorBody};
use crate::agent_data::bounded::{Budget, ITEM_BYTES};
use crate::agent_streams::{
    cursor::WINDOW,
    frame::{Frame, Kind},
    hash,
};
use rusqlite::{params, Connection};
use serde::{
    de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor},
    Deserialize,
};
use serde_json::value::RawValue;
use std::{
    fs,
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
    sync::{Arc, Mutex},
};

pub struct File {
    file: tempfile::NamedTempFile,
    pub hash: hash::State,
    pub window: String,
}

impl File {
    pub(super) fn path(&self) -> &Path {
        self.file.path()
    }

    pub(crate) fn open(&self) -> io::Result<fs::File> {
        let opened = crate::private_fs::open_regular(self.file.path())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let expected = self.file.as_file().metadata()?;
            let found = opened.metadata()?;
            if (expected.dev(), expected.ino()) != (found.dev(), found.ino()) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "spooled file was replaced",
                ));
            }
        }
        Ok(opened)
    }

    pub fn len(&self) -> u64 {
        self.hash.len()
    }

    pub fn state_bytes(&self) -> Result<Vec<u8>, ErrorBody> {
        stage::check_state_size(self.len())?;
        let mut file = self.open().map_err(stage::io_error)?;
        if file.metadata().map_err(stage::io_error)?.len() != self.len() {
            return Err(stage::malformed("the spooled runner state changed length"));
        }
        let mut bytes = vec![0; self.len() as usize];
        file.read_exact(&mut bytes).map_err(stage::io_error)?;
        if hash::digest_hex(&bytes) != self.hash.hex() {
            return Err(stage::malformed("the spooled runner state changed bytes"));
        }
        Ok(bytes)
    }
}

pub(super) struct Writer {
    file: tempfile::NamedTempFile,
    hash: hash::State,
}

impl Writer {
    pub(super) fn create(folder: &Path) -> Result<Self, ErrorBody> {
        Ok(Self {
            file: crate::private_fs::temp_file_in(folder).map_err(stage::io_error)?,
            hash: hash::State::default(),
        })
    }

    pub(super) fn reset(&mut self) -> Result<(), ErrorBody> {
        self.file.as_file().set_len(0).map_err(stage::io_error)?;
        self.file.rewind().map_err(stage::io_error)?;
        self.hash = hash::State::default();
        Ok(())
    }

    pub(super) fn finish(mut self) -> Result<File, ErrorBody> {
        let len = self.hash.len();
        self.file
            .seek(SeekFrom::Start(len.saturating_sub(WINDOW)))
            .map_err(stage::io_error)?;
        let mut tail = vec![0; len.min(WINDOW) as usize];
        self.file.read_exact(&mut tail).map_err(stage::io_error)?;
        Ok(File {
            file: self.file,
            hash: self.hash,
            window: hash::digest_hex(&tail),
        })
    }
}

impl Write for Writer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = self.file.write(bytes)?;
        self.hash.update(&bytes[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

/// SQLite orders by the first put still present. Raw JSON lives beside the index so
/// SQLite never has to store a whole message as a SQL value.
pub struct Records {
    db: Connection,
    payloads: tempfile::NamedTempFile,
    _dir: crate::private_fs::TempDir,
    end: u64,
}

pub(crate) type RecordSpool = Arc<Mutex<Records>>;

pub(crate) fn lock(records: &RecordSpool) -> std::sync::MutexGuard<'_, Records> {
    records.lock().expect("native record spool lock")
}

#[derive(Deserialize)]
struct Id {
    id: String,
}

impl Records {
    pub(crate) fn create(folder: &Path) -> Result<Self, ErrorBody> {
        let dir = crate::private_fs::temp_dir_in(folder, |path, error| {
            tracing::warn!(path = %path.display(), %error, "could not remove receive spool");
        })
        .map_err(stage::io_error)?;
        let path = dir.path().join("index.sqlite");
        drop(crate::private_fs::create_file(&path).map_err(stage::io_error)?);
        let db = Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )
        .map_err(stage::io_error)?;
        cortexkit_store::prepare_sqlite_connection(&db).map_err(stage::io_error)?;
        // The spool is rebuilt from the sealed cut on retry. It is not a recovery log.
        db.execute_batch(
            "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;
                          PRAGMA cache_size=-2048; PRAGMA temp_store=FILE;
                          CREATE TABLE record (
                              ord INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL,
                              off INTEGER NOT NULL, len INTEGER NOT NULL,
                              native_len INTEGER, native_hash TEXT
                          );
                          CREATE TABLE file (
                              name TEXT PRIMARY KEY, hash TEXT NOT NULL,
                              off INTEGER NOT NULL, len INTEGER NOT NULL
                          ); BEGIN;",
        )
        .map_err(stage::io_error)?;
        Ok(Self {
            db,
            payloads: crate::private_fs::temp_file_in(dir.path()).map_err(stage::io_error)?,
            _dir: dir,
            end: 0,
        })
    }

    pub(crate) fn finish(self) -> Result<RecordSpool, ErrorBody> {
        self.db.execute_batch("COMMIT;").map_err(stage::io_error)?;
        Ok(Arc::new(Mutex::new(self)))
    }

    fn put(&mut self, id: &str, payload: &[u8]) -> Result<(), ErrorBody> {
        self.payloads.write_all(payload).map_err(stage::io_error)?;
        self.db
            .prepare_cached(
                "INSERT INTO record(id, off, len) VALUES (?1, ?2, ?3)
             ON CONFLICT(id) DO UPDATE SET off=excluded.off, len=excluded.len",
            )
            .and_then(|mut stmt| stmt.execute(params![id, self.end as i64, payload.len() as i64]))
            .map_err(stage::io_error)?;
        self.end += payload.len() as u64;
        Ok(())
    }

    /// Keep the file of a `blob` frame. One sent again under its name replaces the first.
    pub(crate) fn put_file(&mut self, name: &str, bytes: &[u8]) -> Result<(), ErrorBody> {
        self.payloads.write_all(bytes).map_err(stage::io_error)?;
        self.db
            .prepare_cached(
                "INSERT INTO file(name, hash, off, len) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(name) DO UPDATE SET hash=excluded.hash, off=excluded.off, len=excluded.len",
            )
            .and_then(|mut stmt| {
                stmt.execute(params![
                    name,
                    hash::digest_hex(bytes),
                    self.end as i64,
                    bytes.len() as i64
                ])
            })
            .map_err(stage::io_error)?;
        self.end += bytes.len() as u64;
        Ok(())
    }

    /// The kept files' names with their hashes.
    pub(crate) fn files(&self) -> rusqlite::Result<std::collections::BTreeMap<String, String>> {
        self.db
            .prepare("SELECT name, hash FROM file")?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
    }

    /// The bytes of the kept file `name`.
    pub(crate) fn file(&mut self, name: &str) -> Result<Vec<u8>, ErrorBody> {
        let (off, len): (i64, i64) = self
            .db
            .query_row("SELECT off, len FROM file WHERE name=?1", [name], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .map_err(stage::io_error)?;
        let mut bytes = vec![0; len as usize];
        self.payloads
            .seek(SeekFrom::Start(off as u64))
            .and_then(|_| self.payloads.read_exact(&mut bytes))
            .map_err(stage::io_error)?;
        Ok(bytes)
    }

    /// Record every payload's own length and digest as those of the host's row, for a host
    /// whose rows give the stream's bytes again.
    pub(crate) fn index_payloads(&mut self) -> Result<(), ErrorBody> {
        let (mut after, mut left) = (0, true);
        while left {
            let mut digests = Vec::new();
            let mut from = after;
            left = self.visit(&mut from, 256, |payload| {
                digests.push((payload.len() as i64, hash::digest_hex(payload)));
                Ok(())
            })? != 0;
            let ords: Vec<i64> = self
                .db
                .prepare_cached("SELECT ord FROM record WHERE ord>?1 AND ord<=?2 ORDER BY ord")
                .and_then(|mut stmt| {
                    stmt.query_map([after, from], |row| row.get(0))?
                        .collect::<rusqlite::Result<_>>()
                })
                .map_err(stage::io_error)?;
            for (ord, (len, digest)) in ords.into_iter().zip(digests) {
                self.db
                    .prepare_cached("UPDATE record SET native_len=?2, native_hash=?3 WHERE ord=?1")
                    .and_then(|mut stmt| stmt.execute(params![ord, len, digest]))
                    .map_err(stage::io_error)?;
            }
            after = from;
        }
        Ok(())
    }

    /// The digests [`Self::index_payloads`] recorded for those of `ids` that are kept.
    pub(crate) fn digests(
        &self,
        ids: &[&str],
    ) -> rusqlite::Result<std::collections::HashMap<String, String>> {
        let mut found = std::collections::HashMap::with_capacity(ids.len());
        let mut query = self
            .db
            .prepare_cached("SELECT native_hash FROM record WHERE id=?1")?;
        for id in ids {
            let mut rows = query.query([id])?;
            if let Some(row) = rows.next()? {
                found.insert((*id).to_owned(), row.get(0)?);
            }
        }
        Ok(found)
    }

    /// Up to `limit` kept ids after `after`, in the order of their bytes.
    pub(crate) fn ids_after(&self, after: &str, limit: usize) -> rusqlite::Result<Vec<String>> {
        self.db
            .prepare_cached("SELECT id FROM record WHERE id>?1 ORDER BY id LIMIT ?2")?
            .query_map(params![after, limit as i64], |row| row.get(0))?
            .collect()
    }

    pub(crate) fn apply(&mut self, frame: Frame) -> Result<(), ErrorBody> {
        let invalid = |error| {
            stage::malformed(format!(
                "{} frame at {}: {error}",
                frame.kind.name(),
                frame.start
            ))
        };
        match frame.kind {
            Kind::RecordPut => {
                let id = serde_json::from_slice::<Id>(&frame.payload)
                    .map_err(invalid)?
                    .id;
                self.put(&id, &frame.payload)
            }
            Kind::RecordRemove => {
                #[derive(Deserialize)]
                struct Ids {
                    ids: Vec<String>,
                }
                let ids = serde_json::from_slice::<Ids>(&frame.payload)
                    .map_err(invalid)?
                    .ids;
                let mut stmt = self
                    .db
                    .prepare_cached("DELETE FROM record WHERE id=?1")
                    .map_err(stage::io_error)?;
                for id in ids {
                    stmt.execute([id]).map_err(stage::io_error)?;
                }
                Ok(())
            }
            _ => unreachable!("only message frames update the record index"),
        }
    }

    pub(crate) fn snapshot(&mut self, input: impl Read, offset: u64) -> Result<Vec<u8>, ErrorBody> {
        self.snapshot_with_budget(input, offset, &Budget::new(ITEM_BYTES))
    }

    fn snapshot_with_budget(
        &mut self,
        input: impl Read,
        offset: u64,
        budget: &Budget,
    ) -> Result<Vec<u8>, ErrorBody> {
        self.db
            .execute("DELETE FROM record", [])
            .map_err(stage::io_error)?;
        self.payloads
            .as_file()
            .set_len(0)
            .map_err(stage::io_error)?;
        self.payloads.rewind().map_err(stage::io_error)?;
        self.end = 0;
        let mut decoder = serde_json::Deserializer::from_reader(budget.read(input));
        let invalid =
            |error| stage::malformed(format!("record_snapshot frame at {offset}: {error}"));
        let mut snapshot = Snapshot {
            records: self,
            storage_error: None,
            budget,
        };
        let result = (&mut snapshot).deserialize(&mut decoder);
        if let Some(error) = snapshot.storage_error {
            return Err(error);
        }
        let info = result.map_err(invalid)?;
        budget.reset();
        decoder.end().map_err(invalid)?;
        Ok(info.get().as_bytes().to_vec())
    }

    pub(crate) fn contains(&self, id: &str) -> rusqlite::Result<bool> {
        self.db
            .prepare_cached("SELECT 1 FROM record WHERE id=?1")?
            .exists([id])
    }

    pub(crate) fn count(&self) -> rusqlite::Result<u64> {
        self.db.query_row("SELECT count(*) FROM record", [], |row| {
            row.get::<_, i64>(0).map(|count| count as u64)
        })
    }

    pub(crate) fn return_import_seq(&mut self) -> Result<u64, ErrorBody> {
        // OpenCode's session import numbers the settled messages in payload order
        // from 1. Reject a return it would filter rather than replacing the closed copy
        // with a history that cannot pass the receiver's exact verification.
        let count = self.visit(&mut 0, usize::MAX, |payload| {
            let row: serde_json::Value =
                serde_json::from_slice(payload).map_err(stage::io_error)?;
            let settled = match row["type"].as_str() {
                Some("assistant") => row["time"].get("completed").is_some(),
                Some("shell" | "compaction") => row["status"] != "running",
                _ => true,
            };
            if !settled {
                return Err(super::failed(
                    "unsettled_return_history",
                    "OpenCode would omit an unsettled message from the returning history",
                ));
            }
            Ok(())
        })?;
        Ok(count as u64)
    }

    pub(super) fn has_after(&self, after: i64) -> rusqlite::Result<bool> {
        self.db
            .prepare_cached("SELECT 1 FROM record WHERE ord>?1 LIMIT 1")?
            .exists([after])
    }

    pub(crate) fn import_body(&mut self, info: &[u8], folder: &str) -> Result<File, ErrorBody> {
        let check = |bytes: &[u8]| {
            serde_json::from_slice::<&RawValue>(bytes)
                .map(drop)
                .map_err(|why| stage::malformed(why.to_string()))
        };
        let parent = self._dir.path();
        let mut out = io::BufWriter::new(Writer::create(parent)?);
        let mut write = |bytes: &[u8]| out.write_all(bytes).map_err(stage::io_error);
        check(info)?;
        write(b"{\"info\":")?;
        write(info)?;
        write(b",\"messages\":[")?;
        let mut first = true;
        self.visit(&mut 0, usize::MAX, |payload| {
            let raw =
                std::str::from_utf8(payload).map_err(|why| stage::malformed(why.to_string()))?;
            let row = crate::agent_streams::records::portable_row(raw)
                .map_err(|why| stage::malformed(why.to_string()))?;
            if !std::mem::replace(&mut first, false) {
                write(b",")?;
            }
            write(row.as_bytes())
        })?;
        write(b"],\"location\":")?;
        write(
            &serde_json::to_vec(&serde_json::json!({"directory": folder}))
                .expect("folder JSON encodes"),
        )?;
        write(b"}")?;
        out.into_inner().map_err(stage::io_error)?.finish()
    }

    pub(crate) fn visit(
        &mut self,
        after: &mut i64,
        limit: usize,
        mut visit: impl FnMut(&[u8]) -> Result<(), ErrorBody>,
    ) -> Result<usize, ErrorBody> {
        let mut stmt = self
            .db
            .prepare_cached("SELECT ord, off, len FROM record WHERE ord>?1 ORDER BY ord LIMIT ?2")
            .map_err(stage::io_error)?;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let mut rows = stmt
            .query(params![*after, limit])
            .map_err(stage::io_error)?;
        let mut seen = 0;
        let mut bytes = Vec::new();
        while let Some(row) = rows.next().map_err(stage::io_error)? {
            let off = row.get::<_, i64>(1).map_err(stage::io_error)? as u64;
            let len = usize::try_from(row.get::<_, i64>(2).map_err(stage::io_error)?)
                .map_err(stage::io_error)?;
            self.payloads
                .seek(SeekFrom::Start(off))
                .map_err(stage::io_error)?;
            bytes.resize(len, 0);
            self.payloads
                .read_exact(&mut bytes)
                .map_err(stage::io_error)?;
            visit(&bytes)?;
            *after = row.get(0).map_err(stage::io_error)?;
            seen += 1;
        }
        Ok(seen)
    }

    pub(super) fn native_baseline(
        &mut self,
        database: &Path,
        native: &str,
        info: &[u8],
    ) -> Result<Result<crate::agent_streams::cursor::Position, &'static str>, crate::Error> {
        let expected = self.count()?;
        let tx = self.db.transaction()?;
        let position = {
            let mut set = tx.prepare_cached("UPDATE record SET native_len=?2, native_hash=?3 WHERE id=?1 AND native_hash IS NULL")?;
            crate::agent_streams::records::move_baseline(database, native, info, expected, |put| {
                set.execute(params![put.id, put.bytes as i64, put.digest])
                    .map(|rows| rows == 1)
            })?
        };
        if position.is_ok() {
            tx.commit()?;
        }
        Ok(position)
    }

    pub(super) fn visit_native(
        &self,
        mut visit: impl FnMut(String, i64, String) -> rusqlite::Result<()>,
    ) -> rusqlite::Result<()> {
        let mut stmt = self
            .db
            .prepare("SELECT id, native_len, native_hash FROM record")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            visit(row.get(0)?, row.get(1)?, row.get(2)?)?;
        }
        Ok(())
    }
}

struct Snapshot<'a> {
    records: &'a mut Records,
    storage_error: Option<ErrorBody>,
    budget: &'a Budget,
}

impl<'de> DeserializeSeed<'de> for &mut Snapshot<'_> {
    type Value = Box<RawValue>;

    fn deserialize<D: serde::Deserializer<'de>>(self, decoder: D) -> Result<Self::Value, D::Error> {
        decoder.deserialize_struct("Snapshot", &["info", "messages"], self)
    }
}

impl<'de> Visitor<'de> for &mut Snapshot<'_> {
    type Value = Box<RawValue>;

    fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("session info and a list of messages")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
        let mut info = None;
        let mut messages = false;
        loop {
            self.budget.reset();
            let Some(key) = map.next_key::<String>()? else {
                break;
            };
            self.budget.reset();
            match key.as_str() {
                "info" if info.is_none() => info = Some(map.next_value()?),
                "messages" if !messages => {
                    map.next_value_seed(Messages(self))?;
                    messages = true;
                }
                "info" => return Err(de::Error::duplicate_field("info")),
                "messages" => return Err(de::Error::duplicate_field("messages")),
                _ => {
                    map.next_value::<de::IgnoredAny>()?;
                }
            }
        }
        if !messages {
            return Err(de::Error::missing_field("messages"));
        }
        info.ok_or_else(|| de::Error::missing_field("info"))
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Self::Value, S::Error> {
        self.budget.reset();
        let info = seq
            .next_element()?
            .ok_or_else(|| de::Error::invalid_length(0, &self))?;
        self.budget.reset();
        seq.next_element_seed(Messages(self))?
            .ok_or_else(|| de::Error::invalid_length(1, &self))?;
        Ok(info)
    }
}

struct Messages<'a, 'b>(&'a mut Snapshot<'b>);

impl<'de> DeserializeSeed<'de> for Messages<'_, '_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(self, decoder: D) -> Result<(), D::Error> {
        decoder.deserialize_seq(self)
    }
}

impl<'de> Visitor<'de> for Messages<'_, '_> {
    type Value = ();

    fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("a list of messages")
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<(), S::Error> {
        loop {
            self.0.budget.reset();
            let Some(message) = seq.next_element::<Box<RawValue>>()? else {
                break;
            };
            let id = serde_json::from_str::<Id>(message.get())
                .map_err(de::Error::custom)?
                .id;
            if let Err(error) = self.0.records.put(&id, message.get().as_bytes()) {
                self.0.storage_error = Some(error);
                return Err(de::Error::custom("could not spool snapshot message"));
            }
        }
        Ok(())
    }
}

#[cfg(all(any(test, feature = "test-seams"), unix))]
#[test]
fn move_record_spool_does_not_inherit_public_parent_permissions() {
    use std::os::unix::fs::PermissionsExt;
    let parent = crate::tests::module_data_dir();
    fs::set_permissions(parent.path(), fs::Permissions::from_mode(0o755)).unwrap();
    let records = Records::create(parent.path()).unwrap();
    let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(records._dir.path()), 0o700);
    assert_eq!(mode(&records._dir.path().join("index.sqlite")), 0o600);
}

#[cfg(any(test, feature = "test-seams"))]
#[test]
fn move_snapshot_bounds_each_raw_message_and_metadata_item_not_the_whole_frame() {
    use serde_json::json;
    let parent = crate::tests::module_data_dir();
    let mut records = Records::create(parent.path()).unwrap();
    let rows = (0..20)
        .map(|id| json!({"id":id.to_string()}))
        .collect::<Vec<_>>();
    let frame = json!({"info":{"id":"session"},"messages":rows}).to_string();
    let decode = |records: &mut Records, frame: &str| {
        records.snapshot_with_budget(frame.as_bytes(), 0, &Budget::new(64))
    };
    assert!(frame.len() > 64);
    decode(&mut records, &frame).unwrap();
    assert_eq!(records.count().unwrap(), 20);

    let long = "x".repeat(128);
    for frame in [
        json!({"messages":[], "info":{"id":long}}),
        json!({"messages":[{"id":"m1","body":long}], "info":{}}),
        json!({"messages":[], "info":{}, "metadata":long}),
    ] {
        let error = decode(&mut records, &frame.to_string()).unwrap_err();
        assert!(
            error.message.contains("cut item exceeds 256 MiB"),
            "{error:?}"
        );
    }
}
