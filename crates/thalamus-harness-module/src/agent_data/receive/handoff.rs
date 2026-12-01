//! Continue the producer from the verified cut and the receiver's local host data.
use super::{cuts, failed, host::Target, ErrorBody, Host, Loaded, Pending};
use crate::agent_streams::{
    cursor::{Cursor, Position, Put, Unconfirmed, WINDOW},
    hash, records,
};
use cortexkit_store::SqliteStore;
use rusqlite::{params, Transaction};
use std::collections::BTreeSet;

pub(super) struct Seed {
    cursor: Cursor,
    records: Vec<Put>,
}

pub(super) async fn prepare(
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
            let ids = loaded
                .stream
                .replay
                .records
                .iter()
                .map(|(id, _)| id.clone())
                .collect();
            tokio::task::spawn_blocking(move || {
                records::move_baseline(&database, &native, &info, &ids)
            })
            .await
            .map_err(cuts::store_error)?
            .map_err(|why| failed("stream_source_mismatch", why.to_string()))?
        }
        Target::File(_) => {
            let file = loaded.file.clone();
            let position = tokio::task::spawn_blocking(move || {
                // Pi's verified local bytes already include the replacement first line:
                // this offset is the raw journal length plus the change in header length,
                // not the framed Engram offset used below.
                let mut prefix = hash::State::default();
                prefix.update(&file);
                Position::File {
                    offset: file.len() as u64,
                    prefix: hash::save(&prefix),
                    window: hash::digest_hex(&file[file.len().saturating_sub(WINDOW as usize)..]),
                }
            })
            .await
            .map_err(cuts::store_error)?;
            (position, Vec::new())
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
    pub(super) fn write(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        let c = &self.cursor;
        let end = i64::try_from(c.end).map_err(|_| rusqlite::Error::InvalidQuery)?;
        tx.execute(
            "INSERT INTO harness_runner_move_stream
                (session_ref, container, harness, native_session, host_version, stream_end,
                 hash_state, position, unconfirmed, cloud_end, covered, updated_at_ms, first_fill_end)
             VALUES (?1,?1,?2,?3,?4,?5,?6,?7,?8,?5,1,?9,?5)",
            params![c.session_ref, c.harness, c.native_session, c.host_version, end, c.hash,
                serde_json::to_string(&c.position).expect("a cursor position encodes"),
                serde_json::to_string(&c.unconfirmed).expect("a cursor's rewind points encode"),
                crate::now().0 as i64],
        )?;
        let mut insert = tx.prepare(
            "INSERT INTO harness_runner_move_stream_id
                (session_ref, record_id, bytes, digest, put_at) VALUES (?1,?2,?3,?4,?5)",
        )?;
        for put in &self.records {
            insert.execute(params![
                c.session_ref,
                put.id,
                put.bytes as i64,
                put.digest,
                end
            ])?;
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
// from offset zero over the existing cut.
const FENCES: &str = "FROM runner_move_receive r WHERE (
    NOT ?1 OR NOT EXISTS (
        SELECT 1 FROM runner_move_cut c JOIN harness_runner_move_stream s
        ON s.session_ref = r.session_ref AND s.container = r.session_ref
        WHERE c.cut_id=r.cut_id AND c.step='activated' AND s.first_fill_end IS NOT NULL))";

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
    Ok(db.with_read(|conn| {
        conn.query_row(
            &format!("SELECT EXISTS(SELECT 1 {FENCES} AND r.session_ref=?2)"),
            params![session_ref_naming, key],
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
