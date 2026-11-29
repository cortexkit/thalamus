//! Session-owned upload bytes and the ordered file parts of accepted sends.
//!
//! An upload's bytes are append-only chunk rows keyed by their offset, so an append
//! writes only its own chunk and the upload row's fixed-size progress: the accepted
//! byte count and the resumable SHA-256 state over those bytes. Commit checks the
//! declared size and digest against that state without reading the bytes back.
use super::*;
use crate::sqlite_integer::{read_optional_u64, read_u64, sql_i64};
use crate::stream_digest;

pub(crate) const NAMESPACE: &str = "runner_uploads";
pub(crate) const VERSION: u32 = 1;
pub(crate) const SESSION_UPLOAD_COUNT: u64 = 2_000;
pub(crate) const SESSION_UPLOAD_BYTES: u64 = 1 << 30;
const UNREFERENCED_UPLOAD_MS: u64 = 24 * 60 * 60 * 1000;

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, &[cortexkit_store::Migration {
        version: VERSION,
        statements: "CREATE TABLE harness_runner_upload (session_ref TEXT NOT NULL, upload_id TEXT NOT NULL, mime TEXT NOT NULL, size INTEGER NOT NULL, sha256 TEXT NOT NULL, committed_at INTEGER, received INTEGER NOT NULL DEFAULT 0, digest_state TEXT, gone INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(session_ref,upload_id));
        CREATE TABLE harness_runner_upload_chunk (session_ref TEXT NOT NULL, upload_id TEXT NOT NULL, offset INTEGER NOT NULL, data BLOB NOT NULL, PRIMARY KEY(session_ref,upload_id,offset));
        CREATE TABLE harness_runner_upload_send (session_ref TEXT NOT NULL, delivery_id TEXT NOT NULL, uploads TEXT NOT NULL, PRIMARY KEY(session_ref,delivery_id));
        CREATE UNIQUE INDEX harness_runner_upload_delivery ON harness_runner_upload_send(delivery_id);
        CREATE TABLE harness_runner_upload_digest (session_ref TEXT NOT NULL, sha256 TEXT NOT NULL, upload_id TEXT NOT NULL, delivery_id TEXT NOT NULL, PRIMARY KEY(session_ref,sha256,upload_id,delivery_id));",
    }])?.store_ahead() {
        return Err("runner uploads schema ahead".into());
    }
    Ok(())
}

/// An upload's metadata and progress, never its bytes.
pub(crate) struct Upload {
    pub gone: bool,
    pub mime: String,
    pub size: u64,
    pub sha256: String,
    pub committed_at: Option<u64>,
    /// Decoded bytes accepted so far: the full size once committed.
    pub received: u64,
    /// SHA-256 state over the accepted bytes, while the upload is open.
    pub digest_state: Option<String>,
}

/// The string and chunk-data bytes the upload-table functions read and wrote on the
/// calling thread, for the cost tests.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct UploadIo {
    pub read_bytes: usize,
    pub written_bytes: usize,
}
#[cfg(test)]
thread_local! {
    static UPLOAD_IO: std::cell::Cell<UploadIo> = const { std::cell::Cell::new(UploadIo { read_bytes: 0, written_bytes: 0 }) };
}
fn count_io(read: usize, written: usize) {
    #[cfg(test)]
    UPLOAD_IO.with(|io| {
        let mut value = io.get();
        value.read_bytes += read;
        value.written_bytes += written;
        io.set(value);
    });
    #[cfg(not(test))]
    let _ = (read, written);
}

fn upload_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Upload> {
    let upload = Upload {
        mime: r.get(0)?,
        size: read_u64(r, 1)?,
        sha256: r.get(2)?,
        committed_at: read_optional_u64(r, 3)?,
        received: read_u64(r, 4)?,
        digest_state: r.get(5)?,
        gone: r.get(6)?,
    };
    count_io(
        upload.mime.len()
            + upload.sha256.len()
            + upload.digest_state.as_ref().map_or(0, String::len),
        0,
    );
    Ok(upload)
}

/// The bytes `[start, end)` of `upload_id`'s chunks, read only from the chunks that
/// overlap that range.
fn chunk_range(
    conn: &rusqlite::Connection,
    session_ref: &str,
    upload_id: &str,
    start: u64,
    end: u64,
) -> rusqlite::Result<Vec<u8>> {
    let mut statement = conn.prepare_cached(
        "SELECT offset, data FROM harness_runner_upload_chunk
         WHERE session_ref=?1 AND upload_id=?2 AND offset < ?4 AND offset + length(data) > ?3
         ORDER BY offset",
    )?;
    let mut out = Vec::with_capacity(end.saturating_sub(start).min(1 << 24) as usize);
    let rows = statement.query_map(
        params![
            session_ref,
            upload_id,
            start as i64,
            end.min(i64::MAX as u64) as i64
        ],
        |r| Ok((read_u64(r, 0)?, r.get::<_, Vec<u8>>(1)?)),
    )?;
    for row in rows {
        let (offset, data) = row?;
        count_io(data.len(), 0);
        let from = start.saturating_sub(offset).min(data.len() as u64) as usize;
        let to = end.saturating_sub(offset).min(data.len() as u64) as usize;
        out.extend_from_slice(&data[from..to]);
    }
    Ok(out)
}

/// Store one chunk of `upload_id` at `offset`.
fn write_chunk(
    conn: &rusqlite::Connection,
    session_ref: &str,
    upload_id: &str,
    offset: u64,
    data: &[u8],
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO harness_runner_upload_chunk VALUES (?1,?2,?3,?4)",
        params![session_ref, upload_id, sql_i64(offset)?, data],
    )?;
    count_io(0, data.len());
    Ok(())
}

impl Tx<'_> {
    pub(crate) fn upload(&self, id: &str) -> rusqlite::Result<Option<Upload>> {
        self.tx.query_row("SELECT mime,size,sha256,committed_at,received,digest_state,gone FROM harness_runner_upload WHERE session_ref=?1 AND upload_id=?2", params![self.session_ref,id], upload_row).optional()
    }
    pub(crate) fn begin_upload(
        &self,
        id: &str,
        request: &cortexkit_role_llm_runner::attachments::UploadBeginRequest,
    ) -> rusqlite::Result<()> {
        let state = stream_digest::State::default()
            .save()
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(e.to_string().into()))?;
        self.tx.execute("INSERT INTO harness_runner_upload(session_ref,upload_id,mime,size,sha256,received,digest_state) VALUES (?1,?2,?3,?4,?5,0,?6)", params![self.session_ref,id,request.mime,sql_i64(request.bytes)?,request.sha256,state])?;
        Ok(())
    }

    /// Reserve the declared size while inserting the upload, in one writer transaction.
    pub(crate) fn reserve_upload(
        &self,
        id: &str,
        request: &cortexkit_role_llm_runner::attachments::UploadBeginRequest,
    ) -> rusqlite::Result<bool> {
        let (count, bytes): (u64, u64) = self.tx.query_row(
            "SELECT count(*), coalesce(sum(size),0) FROM harness_runner_upload
             WHERE session_ref=?1 AND gone=0",
            [self.session_ref],
            |row| Ok((read_u64(row, 0)?, read_u64(row, 1)?)),
        )?;
        if count >= SESSION_UPLOAD_COUNT
            || bytes.saturating_add(request.bytes) > SESSION_UPLOAD_BYTES
        {
            return Ok(false);
        }
        self.begin_upload(id, request)?;
        Ok(true)
    }

    fn expired_uploads(&self, now: u64, limit: usize) -> rusqlite::Result<Vec<String>> {
        let Some(cutoff) = now.checked_sub(UNREFERENCED_UPLOAD_MS) else {
            return Ok(Vec::new());
        };
        let mut statement = self.tx.prepare_cached(
            "SELECT upload_id FROM harness_runner_upload u
             WHERE session_ref=?1 AND gone=0 AND committed_at<=?2
             AND NOT EXISTS (SELECT 1 FROM harness_runner_upload_digest d
                 WHERE d.session_ref=u.session_ref AND d.sha256=u.sha256 AND d.upload_id=u.upload_id)
             LIMIT ?3",
        )?;
        let ids = statement.query_map(
            params![self.session_ref, sql_i64(cutoff)?, sql_i64(limit)?],
            |row| row.get(0),
        )?;
        ids.collect()
    }

    pub(crate) fn has_expired_uploads(&self, now: u64) -> rusqlite::Result<bool> {
        Ok(!self.expired_uploads(now, 1)?.is_empty())
    }

    pub(crate) fn expire_uploads(&self, now: u64) -> rusqlite::Result<()> {
        for id in self.expired_uploads(now, 32)? {
            self.tx.execute(
                "DELETE FROM harness_runner_upload_chunk WHERE session_ref=?1 AND upload_id=?2",
                params![self.session_ref, id],
            )?;
            self.tx.execute(
                "DELETE FROM harness_runner_upload WHERE session_ref=?1 AND upload_id=?2",
                params![self.session_ref, id],
            )?;
        }
        Ok(())
    }
    /// Store one appended chunk at `offset` and the upload's new progress. No chunk
    /// stored before is read or rewritten.
    pub(crate) fn append_upload_chunk(
        &self,
        id: &str,
        offset: u64,
        bytes: &[u8],
        digest_state: &str,
    ) -> rusqlite::Result<()> {
        write_chunk(self.tx, self.session_ref, id, offset, bytes)?;
        let received = offset + bytes.len() as u64;
        self.tx.execute(
            "UPDATE harness_runner_upload SET received=?3, digest_state=?4 WHERE session_ref=?1 AND upload_id=?2",
            params![self.session_ref, id, sql_i64(received)?, digest_state],
        )?;
        count_io(0, digest_state.len());
        Ok(())
    }
    pub(crate) fn commit_upload(&self, id: &str, at: u64) -> rusqlite::Result<()> {
        self.tx.execute(
            "UPDATE harness_runner_upload SET committed_at=?3, digest_state=NULL WHERE session_ref=?1 AND upload_id=?2",
            params![self.session_ref, id, sql_i64(at)?],
        )?;
        Ok(())
    }
    /// The bytes `[start, end)` of an upload of this session.
    pub(crate) fn upload_range(&self, id: &str, start: u64, end: u64) -> rusqlite::Result<Vec<u8>> {
        chunk_range(self.tx, self.session_ref, id, start, end)
    }
    /// Record the uploads an accepted send named, in order, and each one under its
    /// digest, so a media read finds the upload without scanning sends.
    pub(crate) fn send_uploads(&self, delivery_id: &str, ids: &[String]) -> rusqlite::Result<()> {
        if !ids.is_empty() {
            self.tx.execute(
                "INSERT INTO harness_runner_upload_send VALUES (?1,?2,?3)",
                params![self.session_ref, delivery_id, encode(&ids)?],
            )?;
            for id in ids {
                self.tx.execute(
                    "INSERT OR IGNORE INTO harness_runner_upload_digest
                     SELECT session_ref, sha256, upload_id, ?3 FROM harness_runner_upload
                     WHERE session_ref=?1 AND upload_id=?2",
                    params![self.session_ref, id, delivery_id],
                )?;
            }
        }
        Ok(())
    }
    /// Name `from`'s uploads under the delivery `to` too: a send handed over under a new
    /// delivery id carries the same files.
    pub(crate) fn copy_send_uploads(&self, from: &str, to: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_upload_send
             SELECT session_ref, ?3, uploads FROM harness_runner_upload_send
             WHERE session_ref=?1 AND delivery_id=?2",
            params![self.session_ref, from, to],
        )?;
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_upload_digest
             SELECT session_ref, sha256, upload_id, ?3 FROM harness_runner_upload_digest
             WHERE session_ref=?1 AND delivery_id=?2",
            params![self.session_ref, from, to],
        )?;
        Ok(())
    }
    /// The uploads with digest `sha256` that a send named, with that send's delivery.
    pub(crate) fn sent_uploads_with_digest(
        &self,
        sha256: &str,
    ) -> rusqlite::Result<Vec<(String, String)>> {
        let mut statement = self.tx.prepare_cached(
            "SELECT upload_id, delivery_id FROM harness_runner_upload_digest
             WHERE session_ref=?1 AND sha256=?2",
        )?;
        let rows = statement.query_map(params![self.session_ref, sha256], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
        rows.collect()
    }
}

impl super::Store {
    #[track_caller]
    pub(crate) fn lose_open_uploads(&self) -> Result<(), Error> {
        let _timing = super::WriterTiming::at_open();
        self.db.with_conn_fenced(|tx| {
            tx.execute(
                "DELETE FROM harness_runner_upload_chunk WHERE EXISTS(SELECT 1 FROM harness_runner_upload u
                 WHERE u.session_ref=harness_runner_upload_chunk.session_ref
                   AND u.upload_id=harness_runner_upload_chunk.upload_id AND u.committed_at IS NULL)",
                [],
            )?;
            tx.execute(
                "UPDATE harness_runner_upload SET gone=1, received=0, digest_state=NULL WHERE committed_at IS NULL",
                [],
            )?;
            Ok(())
        })?;
        Ok(())
    }
    /// The files the send behind delivery `delivery_id` attached, in order: each upload's
    /// type and bytes. Empty for a send that attached none.
    pub(crate) fn delivery_uploads(
        &self,
        delivery_id: &str,
    ) -> Result<Vec<(String, Vec<u8>)>, Error> {
        Ok(self
            .db
            .with_conn(|conn| delivery_uploads(conn, delivery_id))?)
    }
    /// The type of each file the send behind delivery `delivery_id` attached, in order,
    /// without reading the files' bytes. Empty for a send that attached none.
    pub(crate) fn delivery_upload_types(&self, delivery_id: &str) -> Result<Vec<String>, Error> {
        Ok(self
            .db
            .with_conn(|conn| delivery_upload_types(conn, delivery_id))?)
    }
}

fn delivery_uploads(
    conn: &rusqlite::Connection,
    delivery_id: &str,
) -> rusqlite::Result<Vec<(String, Vec<u8>)>> {
    let row: Option<(String, String)> = conn
        .query_row(
            "SELECT session_ref,uploads FROM harness_runner_upload_send WHERE delivery_id=?1",
            [delivery_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((session, ids)) = row else {
        return Ok(Vec::new());
    };
    let ids: Vec<String> = decode(&ids)?;
    ids.into_iter()
        .map(|id| {
            let (mime, size): (String, u64) = conn.query_row(
                "SELECT mime,size FROM harness_runner_upload
                 WHERE session_ref=?1 AND upload_id=?2 AND committed_at IS NOT NULL AND gone=0",
                params![session, id],
                |r| Ok((r.get(0)?, read_u64(r, 1)?)),
            )?;
            Ok((mime, chunk_range(conn, &session, &id, 0, size)?))
        })
        .collect()
}

fn delivery_upload_types(
    conn: &rusqlite::Connection,
    delivery_id: &str,
) -> rusqlite::Result<Vec<String>> {
    let row: Option<(String, String)> = conn
        .query_row(
            "SELECT session_ref,uploads FROM harness_runner_upload_send WHERE delivery_id=?1",
            [delivery_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((session, ids)) = row else {
        return Ok(Vec::new());
    };
    let ids: Vec<String> = decode(&ids)?;
    ids.into_iter()
        .map(|id| {
            conn.query_row(
                "SELECT mime FROM harness_runner_upload
                 WHERE session_ref=?1 AND upload_id=?2 AND committed_at IS NOT NULL AND gone=0",
                params![session, id],
                |r| r.get(0),
            )
        })
        .collect()
}
