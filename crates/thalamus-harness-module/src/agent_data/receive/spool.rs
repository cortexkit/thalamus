//! Private, disposable native data derived from a verified cut.
use super::{stage, ErrorBody};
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

pub(super) struct File {
    file: tempfile::NamedTempFile,
    pub hash: hash::State,
    pub window: String,
}

impl File {
    pub(super) fn path(&self) -> &Path {
        self.file.path()
    }

    pub(super) fn open(&self) -> io::Result<fs::File> {
        self.file.reopen()
    }

    pub(super) fn len(&self) -> u64 {
        self.hash.len()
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
pub(super) struct Records {
    db: Connection,
    payloads: tempfile::NamedTempFile,
    _dir: tempfile::TempDir,
    end: u64,
}

pub(super) type RecordSpool = Arc<Mutex<Records>>;

pub(super) fn lock(records: &RecordSpool) -> std::sync::MutexGuard<'_, Records> {
    records.lock().expect("native record spool lock")
}

#[derive(Deserialize)]
struct Id {
    id: String,
}

impl Records {
    pub(super) fn create(folder: &Path) -> Result<Self, ErrorBody> {
        let dir = tempfile::Builder::new()
            .permissions(private_permissions(folder)?)
            .tempdir_in(folder)
            .map_err(stage::io_error)?;
        let db = Connection::open(dir.path().join("index.sqlite")).map_err(stage::io_error)?;
        // The spool is rebuilt from the sealed cut on retry. It is not a recovery log.
        db.execute_batch(
            "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;
                          PRAGMA cache_size=-2048; PRAGMA temp_store=FILE;
                          CREATE TABLE record (
                              ord INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL,
                              off INTEGER NOT NULL, len INTEGER NOT NULL,
                              native_len INTEGER, native_hash TEXT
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

    pub(super) fn finish(self) -> Result<RecordSpool, ErrorBody> {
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

    pub(super) fn apply(&mut self, frame: Frame) -> Result<(), ErrorBody> {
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

    pub(super) fn snapshot(&mut self, input: impl Read, offset: u64) -> Result<Vec<u8>, ErrorBody> {
        self.db
            .execute("DELETE FROM record", [])
            .map_err(stage::io_error)?;
        self.payloads
            .as_file()
            .set_len(0)
            .map_err(stage::io_error)?;
        self.payloads.rewind().map_err(stage::io_error)?;
        self.end = 0;
        let mut decoder = serde_json::Deserializer::from_reader(input);
        let invalid =
            |error| stage::malformed(format!("record_snapshot frame at {offset}: {error}"));
        let mut snapshot = Snapshot {
            records: self,
            storage_error: None,
        };
        let result = (&mut snapshot).deserialize(&mut decoder);
        if let Some(error) = snapshot.storage_error {
            return Err(error);
        }
        let info = result.map_err(invalid)?;
        decoder.end().map_err(invalid)?;
        Ok(info.get().as_bytes().to_vec())
    }

    pub(super) fn contains(&self, id: &str) -> rusqlite::Result<bool> {
        self.db
            .prepare_cached("SELECT 1 FROM record WHERE id=?1")?
            .exists([id])
    }

    pub(super) fn count(&self) -> rusqlite::Result<u64> {
        self.db.query_row("SELECT count(*) FROM record", [], |row| {
            row.get::<_, i64>(0).map(|count| count as u64)
        })
    }

    pub(super) fn has_after(&self, after: i64) -> rusqlite::Result<bool> {
        self.db
            .prepare_cached("SELECT 1 FROM record WHERE ord>?1 LIMIT 1")?
            .exists([after])
    }

    pub(super) fn import_body(&mut self, info: &[u8], folder: &str) -> Result<File, ErrorBody> {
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
            check(payload)?;
            if !std::mem::replace(&mut first, false) {
                write(b",")?;
            }
            write(payload)
        })?;
        write(b"],\"location\":")?;
        write(
            &serde_json::to_vec(&serde_json::json!({"directory": folder}))
                .expect("folder JSON encodes"),
        )?;
        write(b"}")?;
        out.into_inner().map_err(stage::io_error)?.finish()
    }

    pub(super) fn visit(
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
    ) -> Result<crate::agent_streams::cursor::Position, crate::Error> {
        let expected = self.count()?;
        let tx = self.db.transaction()?;
        let position = {
            let mut set = tx.prepare_cached("UPDATE record SET native_len=?2, native_hash=?3 WHERE id=?1 AND native_hash IS NULL")?;
            crate::agent_streams::records::move_baseline(database, native, info, expected, |put| {
                set.execute(params![put.id, put.bytes as i64, put.digest])
                    .map(|rows| rows == 1)
            })?
        };
        tx.commit()?;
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

fn private_permissions(path: &Path) -> Result<fs::Permissions, ErrorBody> {
    fs::metadata(path)
        .map(|meta| meta.permissions())
        .map_err(stage::io_error)
}

struct Snapshot<'a> {
    records: &'a mut Records,
    storage_error: Option<ErrorBody>,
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
        while let Some(key) = map.next_key::<String>()? {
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
        let info = seq
            .next_element()?
            .ok_or_else(|| de::Error::invalid_length(0, &self))?;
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
        while let Some(message) = seq.next_element::<Box<RawValue>>()? {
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
