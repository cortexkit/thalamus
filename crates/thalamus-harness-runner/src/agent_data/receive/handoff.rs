//! Continue the producer from the verified cut and the receiver's local host data.
use super::{failed, host::Target, spool, stage, ErrorBody, Host, Loaded, Pending};
use crate::agent_streams::{
    cursor::{position_columns, put_apart, Cursor, Position, Unconfirmed},
    hash,
};
use cortexkit_store::SqliteStore;
use rusqlite::{params, Transaction};
use std::collections::BTreeSet;

pub struct Seed {
    cursor: Cursor,
    records: Option<spool::RecordSpool>,
}

pub async fn prepare(
    key: &str,
    pending: &Pending,
    loaded: &Loaded,
    target: &Target<'_>,
    host: &dyn Host,
) -> Result<Seed, ErrorBody> {
    let (position, records) = match target {
        Target::OpenCode(server, native) => {
            let database = host.stream_database().ok_or_else(|| {
                failed(
                    "stream_source_missing",
                    "the OpenCode database path is unavailable",
                )
            })?;
            let info = server.session_info(native).await?.ok_or_else(|| {
                failed(
                    "stream_source_missing",
                    "OpenCode no longer holds the imported session",
                )
            })?;
            let info = serde_json::to_vec(&info).expect("session info encodes");
            let native = pending.native.clone();
            let records = loaded.records().clone();
            let position = stage::blocking({
                let records = records.clone();
                move || {
                    let mut index = spool::lock(&records);
                    index
                        .native_baseline(&database, &native, &info)
                        .map_err(stage::io_error)?
                        .map_err(|why| failed("stream_source_mismatch", why))
                }
            })
            .await?;
            (position, Some(records))
        }
        Target::Chat(chat) => {
            let records = loaded.records().clone();
            let info = loaded.stream.info.clone().expect("validated session info");
            let file = chat.place_file()?;
            let position = stage::blocking({
                let records = records.clone();
                move || {
                    crate::agent_streams::journal::write::position(&file, &info, &records)
                        .map_err(super::chat::refused)
                }
            })
            .await?;
            (position, Some(records))
        }
        Target::File(..) => {
            let file = loaded.journal();
            // Pi's local journal already includes the rewritten first line. Its
            // byte length is the next journal read position, not the stream offset.
            (
                Position::File {
                    offset: file.len(),
                    prefix: hash::save(&file.hash),
                    window: file.window.clone(),
                },
                None,
            )
        }
    };
    let end = pending.digest.end;
    let hash = hash::save(&loaded.stream.hash);
    Ok(Seed {
        cursor: Cursor {
            session_ref: key.to_owned(),
            container: key.to_owned(),
            harness: pending.kind.harness().into(),
            native_session: pending.native.clone(),
            host_version: pending.version.clone(),
            end,
            hash: hash.clone(),
            unconfirmed: vec![Unconfirmed {
                end,
                hash,
                position: position.clone(),
            }],
            position,
            cloud: end,
            covered: true,
            first_fill_end: Some(end),
            partial: None,
            retention: None,
        },
        records,
    })
}

impl Seed {
    pub fn write(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        let c = &self.cursor;
        let end = i64::try_from(c.end).map_err(|_| rusqlite::Error::InvalidQuery)?;
        let (position, unconfirmed) = position_columns(c);
        put_apart(tx, "harness_runner_move_stream", c)?;
        tx.execute(
            "INSERT INTO harness_runner_move_stream
                (session_ref, container, harness, native_session, host_version, stream_end,
                 hash_state, position, unconfirmed, cloud_end, covered, updated_at_ms, first_fill_end)
             VALUES (?1,?1,?2,?3,?4,?5,?6,?7,?8,?5,1,?9,?5)",
            params![c.session_ref, c.harness, c.native_session, c.host_version, end, c.hash,
                position, unconfirmed,
                crate::now().0 as i64],
        )?;
        if let Some(records) = &self.records {
            let mut insert = tx.prepare(
                "INSERT INTO harness_runner_move_stream_id
                     (session_ref, record_id, bytes, digest, put_at) VALUES (?1,?2,?3,?4,?5)",
            )?;
            spool::lock(records).visit_native(|id, len, digest| {
                insert.execute(params![c.session_ref, id, len, digest, end])?;
                Ok(())
            })?;
        }
        Ok(())
    }
}

pub(super) fn clear(tx: &Transaction<'_>, key: &str) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM harness_runner_move_stream_id WHERE session_ref=?1",
        [key],
    )?;
    tx.execute(
        "DELETE FROM harness_runner_move_stream WHERE session_ref=?1",
        [key],
    )?;
    tx.execute(
        "DELETE FROM harness_runner_journal_position
         WHERE stream='harness_runner_move_stream' AND session_ref=?1",
        [key],
    )?;
    Ok(())
}

/// Equal cuts need no payload transfer. Keep the local cursor only if it still
/// records the complete stream at the returning cut; without it, the receipt cannot stream.
pub(super) fn reuse_exact(
    tx: &Transaction<'_>,
    key: &str,
    pending: &Pending,
) -> rusqlite::Result<()> {
    use rusqlite::OptionalExtension;
    let end = i64::try_from(pending.digest.end).map_err(|_| rusqlite::Error::InvalidQuery)?;
    let saved: Option<String> = tx
        .query_row(
            "SELECT hash_state FROM harness_runner_move_stream
         WHERE session_ref=?1 AND container=?1 AND harness=?2 AND native_session=?3
           AND stream_end=?4 AND first_fill_end IS NOT NULL AND partial IS NULL",
            params![key, pending.kind.harness(), pending.native, end],
            |row| row.get(0),
        )
        .optional()?;
    if !saved
        .as_deref()
        .and_then(|bytes| hash::load(bytes).ok())
        .is_some_and(|hash| hash.hex() == pending.digest.digest)
    {
        clear(tx, key)?;
    }
    Ok(())
}

// Old activated receipts have no seeded cursor. Do not start streaming their history
// from offset zero over the existing cut. A cursor that is there says where the stream
// goes on, also while its first fill is unfinished again: after a restore the producer
// clears that mark until Engram on this computer covers the whole stream.
const FENCES: &str = "FROM runner_move_receive r WHERE (
    NOT ?1 OR NOT EXISTS (
        SELECT 1 FROM runner_move_cut c JOIN harness_runner_move_stream s
        ON s.session_ref = r.session_ref AND s.container = r.session_ref
        WHERE c.cut_id=r.cut_id AND c.step='activated'))";

pub(crate) fn fences(
    db: &SqliteStore,
    session_ref_naming: bool,
) -> Result<BTreeSet<String>, crate::Error> {
    Ok(db.with_read(|conn| {
        conn.prepare(&format!("SELECT r.session_ref {FENCES}"))?
            .query_map([session_ref_naming], |row| row.get(0))?
            .collect()
    })?)
}

pub(crate) fn fenced(
    db: &SqliteStore,
    key: &str,
    session_ref_naming: bool,
) -> Result<bool, crate::Error> {
    Ok(db.with_read(|conn| fenced_in(conn, key, session_ref_naming))?)
}

pub(crate) fn fenced_in(
    conn: &rusqlite::Connection,
    key: &str,
    session_ref_naming: bool,
) -> rusqlite::Result<bool> {
    conn.query_row(
        &format!("SELECT EXISTS(SELECT 1 {FENCES} AND r.session_ref=?2)"),
        params![session_ref_naming, key],
        |row| row.get(0),
    )
}

/// The chats that a move is taking or has taken away from here.
pub(crate) fn moved_away(db: &SqliteStore) -> Result<BTreeSet<String>, crate::Error> {
    Ok(db.with_read(|conn| {
        conn.prepare("SELECT session_ref FROM runner_move_freeze")?
            .query_map([], |row| row.get(0))?
            .collect()
    })?)
}

/// Whether a move once brought the chat here.
pub(crate) fn arrived(db: &SqliteStore, key: &str) -> Result<bool, crate::Error> {
    Ok(db.with_read(|conn| {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM runner_move_receive WHERE session_ref=?1)",
            [key],
            |row| row.get(0),
        )
    })?)
}

pub(crate) fn cut_id(db: &SqliteStore, key: &str) -> Option<String> {
    db.with_read(|conn| {
        conn.query_row(
            "SELECT COALESCE((SELECT cut_id FROM runner_move_freeze WHERE session_ref=?1),
                             (SELECT cut_id FROM runner_move_receive WHERE session_ref=?1))",
            [key],
            |r| r.get(0),
        )
    })
    .ok()
    .flatten()
}
