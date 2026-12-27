//! What the calls of a move with sealed parts keep: the move at its source, its package, and
//! the answers that a repeated request gets again.
//!
//! The rows name the session in a column of another name than `session_ref`, because a
//! frozen session's rows can't be written ([`crate::agent_data::fences`]) and these change
//! while the source is frozen. Each write names the cut that holds the source.

use cortexkit_role_llm_runner::sealed::{FreezeSealedAnswer, FreezeThrough};
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::sqlite_integer::{read_u64, sql_i64};

/// The first idle answer of a freeze: what the later calls of the move rely on.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub(crate) struct Frozen {
    pub through: Option<FreezeThrough>,
    /// `None` when the chat's closed messages can't be sealed.
    pub sealed: Option<FreezeSealedAnswer>,
    /// The other module that a package of this move was written for. It stays when the package
    /// is deleted, because the source may be left after that, and goes with the next freeze,
    /// whose answer a new package has to follow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exported_to: Option<String>,
}

impl Frozen {
    pub(crate) fn exported_elsewhere(&self) -> bool {
        self.exported_to
            .as_deref()
            .is_some_and(|reader| reader != thalamus_harness_support::MODULE_ID)
    }
}

/// A move at its source, from the freeze that took hold until its abort, or until the source
/// is deleted.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SealedMove {
    /// The cut that holds the source ([`crate::runner::harness_move::state`]).
    pub cut: String,
    pub move_id: String,
    pub source: String,
    pub frozen: Option<Frozen>,
    /// The destination started, so the source no longer runs. Only settling a switch after
    /// restoring a backup can undo this mark.
    pub left: bool,
}

/// An exported package. Its bytes are in the move's folder.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Package {
    pub id: String,
    pub cut: String,
    pub reader: String,
    pub bytes: u64,
    pub sha256: String,
    pub entries: u64,
    pub media: (u64, u64),
    pub created_at: u64,
}

const MOVE: &str = "cut_id,move_id,source,frozen,left_at IS NOT NULL";
const PACKAGE: &str =
    "package_id,cut_id,reader,bytes,sha256,entries,media_count,media_bytes,created_at";

fn text(value: &impl Serialize) -> rusqlite::Result<String> {
    serde_json::to_string(value)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

fn json<T: serde::de::DeserializeOwned>(at: usize, text: &str) -> rusqlite::Result<T> {
    serde_json::from_str(text).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(at, rusqlite::types::Type::Text, Box::new(error))
    })
}

fn row(row: &Row<'_>) -> rusqlite::Result<SealedMove> {
    Ok(SealedMove {
        cut: row.get(0)?,
        move_id: row.get(1)?,
        source: row.get(2)?,
        frozen: row
            .get::<_, Option<String>>(3)?
            .map(|text| json(3, &text))
            .transpose()?,
        left: row.get(4)?,
    })
}

fn find(conn: &Connection, column: &str, value: &str) -> rusqlite::Result<Option<SealedMove>> {
    conn.prepare_cached(&format!(
        "SELECT {MOVE} FROM harness_runner_sealed_move WHERE {column}=?1"
    ))?
    .query_row([value], row)
    .optional()
}

pub(crate) fn at_source(conn: &Connection, source: &str) -> rusqlite::Result<Option<SealedMove>> {
    find(conn, "source", source)
}

pub(crate) fn by_cut(conn: &Connection, cut: &str) -> rusqlite::Result<Option<SealedMove>> {
    find(conn, "cut_id", cut)
}

/// The moves named `move_id`. The id is the coordinator's, so more than one is possible.
pub(crate) fn by_move(conn: &Connection, move_id: &str) -> rusqlite::Result<Vec<SealedMove>> {
    conn.prepare_cached(&format!(
        "SELECT {MOVE} FROM harness_runner_sealed_move WHERE move_id=?1 ORDER BY cut_id"
    ))?
    .query_map([move_id], row)?
    .collect()
}

/// Record that `cut` holds `source` for move `move_id`. What an aborted move left there goes.
pub(crate) fn begin(
    conn: &Connection,
    cut: &str,
    move_id: &str,
    source: &str,
) -> rusqlite::Result<()> {
    if let Some(old) = at_source(conn, source)? {
        forget(conn, &old.cut)?;
    }
    conn.execute(
        "INSERT INTO harness_runner_sealed_move(cut_id,move_id,source) VALUES(?1,?2,?3)",
        [cut, move_id, source],
    )?;
    Ok(())
}

pub(crate) fn set_frozen(conn: &Connection, cut: &str, frozen: &Frozen) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE harness_runner_sealed_move SET frozen=?2 WHERE cut_id=?1",
        params![cut, text(frozen)?],
    )?;
    Ok(())
}

pub(crate) fn mark_left(conn: &Connection, cut: &str, now: u64) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE harness_runner_sealed_move SET left_at=COALESCE(left_at,?2) WHERE cut_id=?1",
        params![cut, sql_i64(now)?],
    )?;
    conn.execute(
        "DELETE FROM harness_runner_restored_session
         WHERE session_ref=(SELECT source FROM harness_runner_sealed_move WHERE cut_id=?1)",
        [cut],
    )?;
    Ok(())
}

/// Whether `source` was left and its owner hasn't asked for its deletion since.
pub(crate) fn is_left_and_kept(conn: &Connection, source: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_sealed_move m
         JOIN harness_runner_session s ON s.session_ref=m.source
         WHERE m.source=?1 AND m.left_at IS NOT NULL
           AND json_extract(s.record,'$.released') IS NULL)",
    )?
    .query_row([source], |row| row.get(0))
}

/// Forget the move held by `cut`, with its packages. Their files are the caller's.
pub(crate) fn forget(conn: &Connection, cut: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM harness_runner_sealed_package WHERE cut_id=?1",
        [cut],
    )?;
    conn.execute(
        "DELETE FROM harness_runner_sealed_move WHERE cut_id=?1",
        [cut],
    )?;
    Ok(())
}

/// Record `package` as the only one of its move.
pub(crate) fn put_package(conn: &Connection, package: &Package) -> rusqlite::Result<()> {
    delete_package_of(conn, &package.cut)?;
    conn.execute(
        &format!(
            "INSERT INTO harness_runner_sealed_package({PACKAGE})
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)"
        ),
        params![
            package.id,
            package.cut,
            package.reader,
            sql_i64(package.bytes)?,
            package.sha256,
            sql_i64(package.entries)?,
            sql_i64(package.media.0)?,
            sql_i64(package.media.1)?,
            sql_i64(package.created_at)?,
        ],
    )?;
    Ok(())
}

fn package_row(row: &Row<'_>) -> rusqlite::Result<Package> {
    Ok(Package {
        id: row.get(0)?,
        cut: row.get(1)?,
        reader: row.get(2)?,
        bytes: read_u64(row, 3)?,
        sha256: row.get(4)?,
        entries: read_u64(row, 5)?,
        media: (read_u64(row, 6)?, read_u64(row, 7)?),
        created_at: read_u64(row, 8)?,
    })
}

pub(crate) fn package(conn: &Connection, id: &str) -> rusqlite::Result<Option<Package>> {
    conn.prepare_cached(&format!(
        "SELECT {PACKAGE} FROM harness_runner_sealed_package WHERE package_id=?1"
    ))?
    .query_row([id], package_row)
    .optional()
}

/// The packages written at or before `at`.
pub(crate) fn packages_until(conn: &Connection, at: u64) -> rusqlite::Result<Vec<Package>> {
    conn.prepare(&format!(
        "SELECT {PACKAGE} FROM harness_runner_sealed_package WHERE created_at<=?1"
    ))?
    .query_map([sql_i64(at)?], package_row)?
    .collect()
}

pub(crate) fn delete_package(conn: &Connection, id: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM harness_runner_sealed_package WHERE package_id=?1",
        [id],
    )?;
    Ok(())
}

/// Forget the package of the move that `cut` holds. Whether it had one.
pub(crate) fn delete_package_of(conn: &Connection, cut: &str) -> rusqlite::Result<bool> {
    let gone = conn.execute(
        "DELETE FROM harness_runner_sealed_package WHERE cut_id=?1",
        [cut],
    )?;
    Ok(gone != 0)
}

/// The request and the stored answer under `key` on `route`.
pub(crate) fn reply(
    conn: &Connection,
    route: &str,
    key: &str,
) -> rusqlite::Result<Option<(String, Value)>> {
    conn.prepare_cached(
        "SELECT request,reply FROM harness_runner_sealed_reply WHERE route=?1 AND request_key=?2",
    )?
    .query_row([route, key], |row| {
        Ok((row.get(0)?, json(1, &row.get::<_, String>(1)?)?))
    })
    .optional()
}

/// Keep the first answer under `key`.
pub(crate) fn put_reply(
    conn: &Connection,
    route: &str,
    key: &str,
    request: &str,
    reply: &Value,
    now: u64,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO harness_runner_sealed_reply(route,request_key,request,reply,answered_at)
         VALUES(?1,?2,?3,?4,?5)",
        params![route, key, request, reply.to_string(), sql_i64(now)?],
    )?;
    Ok(())
}

/// Forget the answers given on `route`, whose session is deleted.
pub(crate) fn forget_replies(conn: &Connection, route: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM harness_runner_sealed_reply WHERE route=?1",
        [route],
    )?;
    Ok(())
}
