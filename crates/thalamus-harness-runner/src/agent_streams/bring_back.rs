//! Chats come back by themselves after the store was restored from a backup.
//!
//! A restored store may be out of date about where an agent lives, even when its chat files
//! are intact. Before serving, [`prepare`] lists missing chats for recovery and agent chats
//! whose residence needs checking. Checking does not change what callers can do. Missing chats
//! refuse reads and sends, and the producer leaves their streams alone until recovery is done.
//! An ordinary start does not look for files or list new chats.
//!
//! One background task ([`Service`]) then takes one chat after the other, the one somebody
//! asked for first and the most recently used before the others. It asks whether the chat may
//! come back here ([`may_return`]) and gives it its places on this computer
//! ([`crate::runner::Runner::place_returning`]): the store can be from a computer with other
//! folders. A chat whose folder nobody knows waits for that. Then its data are rebuilt as the
//! operator's restore does ([`super::restore::Restorer::bring_back`]), and what they hold
//! beyond the restored index is taken in ([`crate::runner::Runner::settle_return`]). The list
//! is durable, and a chat leaves it only when all of that is done or nobody wants the chat any
//! more, so a stop at any point goes on at the next start.

use super::cursor::Cursor;
use super::door::{Door, DoorError, Place, Transport};
use super::restore::{held::forget_spool, Refused, Restorer, NEEDS_FOLDER};
use super::sources::Source;
use crate::agent_data::cuts::{self, Closed};
use crate::agent_data::freeze::{Frozen, Returning};
use crate::runner::harness_move::state::{hold_at_source, is_left};
use crate::runner::retention::Wanted;
use crate::runner::returning::{Placed, CHAT_DELETED};
use crate::runner::store::session_parts::decode_record_row;
use crate::runner::{Runner, SessionRecord};
use cortexkit_store::SqliteStore;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::sync::Notify;

#[cfg(test)]
mod tests;

const SECOND: u64 = 1_000;
/// The first pause after a try that failed, doubled after each further one.
const FIRST_PAUSE: u64 = 60 * SECOND;
const LONGEST_PAUSE: u64 = 6 * 60 * 60 * SECOND;
/// The pause while something is away that comes back by itself: the network, a server.
const AWAY: u64 = 30 * SECOND;
/// The pause while the last holder's claim on the chat still runs, or a move goes on.
const CLAIMED: u64 = 2 * 60 * SECOND;
/// The code of a chat whose last holder still has it.
const STREAM_CLAIMED: &str = "stream_claimed";
/// How often a chat that is in use elsewhere, or isn't backed up, is looked at again.
const REST: u64 = 60 * 60 * SECOND;
/// How often a chat without a folder is looked at again.
const FOLDER: u64 = 60 * SECOND;
/// A chat that somebody asks for isn't tried more often than this.
const HURRY: Duration = Duration::from_secs(30);

const WAITING: &str = "waiting";
const CHECK: &str = "check";
pub(super) const WRITTEN_SINCE_RESTORE: &str = "written_since_restore";
/// Nobody can tell whether the chat's harness data are here.
const FILES_UNREADABLE: &str = "chat_files_unreadable";
/// An import into the harness was started and hasn't been checked yet.
const IMPORTING: &str = "importing";
const ELSEWHERE: &str = "elsewhere";
const NOT_BACKED_UP: &str = "not_backed_up";

/// When a chat is due that is in use elsewhere and was deleted here. Its row stays when the
/// chat's other rows are erased: it says that the stream isn't ours to discard, and that no
/// other chat may begin under this name. Nobody waits for it. Only a move that brings the chat
/// here deletes the row.
const PARKED: i64 = i64::MAX;
/// The condition for such a row.
pub(crate) const PARKED_ROW: &str = "state='elsewhere' AND due_at_ms=9223372036854775807";

/// Codes that begin so come from the question where an agent lives.
const RESIDENCE: &str = "residence_";
/// The agent is on its way from one computer to another.
const MOVING: &str = "residence_moving";

fn sql(ms: u64) -> i64 {
    i64::try_from(ms).unwrap_or(i64::MAX)
}

fn has_tables(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema
         WHERE type='table' AND name='harness_runner_bring_back')",
        [],
        |row| row.get(0),
    )
}

/// The store was restored: the next [`prepare`] lists chats that need recovery or checking.
pub(crate) fn owe(conn: &Connection) -> rusqlite::Result<()> {
    if has_tables(conn)? {
        conn.execute(
            "INSERT OR IGNORE INTO harness_runner_bring_back_owed(id) VALUES (1)",
            [],
        )?;
    }
    Ok(())
}

/// Before the runner opens: list recovery and residence work if the store is a
/// `restored` one, now or at a start that stopped before it got this far. Answers whether
/// chats are listed, from now or from an earlier start.
pub fn prepare(store: &SqliteStore, restored: bool) -> Result<bool, crate::Error> {
    prepare_at(store, restored, thalamus_high_water::now_ms)
}

fn prepare_at(
    store: &SqliteStore,
    restored: bool,
    now: impl FnOnce() -> u64,
) -> Result<bool, crate::Error> {
    if restored {
        store.with_conn_fenced(|tx| owe(tx))?;
    }
    list(store, now, &BTreeSet::new())?;
    Ok(store.with_read(|conn| {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_bring_back WHERE due_at_ms<?1)",
            [PARKED],
            |row| row.get(0),
        )
    })?)
}

pub fn prepare_preserving(
    store: &SqliteStore,
    kept: &BTreeSet<String>,
) -> Result<(), crate::Error> {
    list(store, thalamus_high_water::now_ms, kept)
}

fn list(
    store: &SqliteStore,
    now: impl FnOnce() -> u64,
    kept: &BTreeSet<String>,
) -> Result<(), crate::Error> {
    let sessions: Option<Vec<(String, rusqlite::Result<SessionRecord>)>> =
        store.with_read(|conn| {
            let owed: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_bring_back_owed)",
                [],
                |row| row.get(0),
            )?;
            if !owed {
                return Ok(None);
            }
            // The runner hasn't loaded the parts that records share yet, so each record is read
            // together with its own.
            conn.prepare("SELECT session_ref, record FROM harness_runner_session")?
                .query_map([], |row| {
                    Ok((
                        row.get(0)?,
                        decode_record_row(conn, row.get_ref(1)?.as_str()?),
                    ))
                })?
                .collect::<rusqlite::Result<_>>()
                .map(Some)
        })?;
    let Some(sessions) = sessions else {
        return Ok(());
    };
    let now = now();
    let mut databases = HashMap::new();
    let mut listed = Vec::new();
    for (session, record) in sessions {
        if kept.contains(&session) {
            continue;
        }
        let record = match record {
            Ok(record) => record,
            Err(error) => {
                tracing::warn!(target: "agent_streams", %session, %error, "a restored session's record can't be read");
                continue;
            }
        };
        if record.released.is_some() || !super::backs_up(&record) {
            continue;
        }
        let (closed, held) = store.with_read(|conn| {
            Ok((
                cuts::is_closed(conn, &session)?,
                harness_move_holds(conn, &session)?,
            ))
        })?;
        if held {
            continue;
        }
        let agent = super::is_agent_head(&record);
        if closed {
            if agent {
                listed.push((session, CHECK, now));
            }
        } else if let Some((source, _)) = record.content.as_ref().and_then(Source::of) {
            match present(&source, &mut databases) {
                Ok(false) => listed.push((session, WAITING, record.last_activity)),
                Ok(true) if agent => listed.push((session, CHECK, now)),
                Err(error) => {
                    tracing::warn!(target: "agent_streams", %session, %error, "a restored chat's files couldn't be checked");
                    // The background task looks for the files again when it takes the chat.
                    listed.push(if agent {
                        (session, CHECK, now)
                    } else {
                        (session, WAITING, record.last_activity)
                    });
                }
                Ok(true) => {}
            }
        }
    }
    let kept = serde_json::to_string(kept)?;
    store.with_conn_fenced(|tx| {
        // The rows that came with the store describe the computer it was copied from. A chat
        // that was deleted there while it lived elsewhere isn't this computer's either.
        tx.execute(
            &format!(
                "DELETE FROM harness_runner_bring_back WHERE NOT ({PARKED_ROW})
                      AND session_ref NOT IN (SELECT value FROM json_each(?1))"
            ),
            [&kept],
        )?;
        cuts::forget_restored_arrivals(tx, &kept)?;
        for (session, state, used) in &listed {
            tx.execute(
                "INSERT INTO harness_runner_bring_back(session_ref, state, used_at_ms)
                 VALUES (?1, ?2, ?3)",
                params![session, state, sql(*used)],
            )?;
        }
        tx.execute("DELETE FROM harness_runner_bring_back_owed", [])?;
        Ok(())
    })?;
    if !listed.is_empty() {
        tracing::info!(target: "agent_streams", chats = listed.len(),
            "the store was restored; chats are listed for recovery or residence checks");
    }
    Ok(())
}

type Databases = HashMap<PathBuf, crate::host_db::Reader>;

fn harness_move_holds(conn: &Connection, reference: &str) -> rusqlite::Result<bool> {
    Ok(is_left(conn, reference)? || hold_at_source(conn, reference)?.is_some())
}

/// A harness move kept this session out of recovery. Check for its own file or
/// database rows in the harness, and queue recovery with the thaw if they are missing.
pub(crate) fn list_after_thaw(
    conn: &Connection,
    reference: &str,
    record: &SessionRecord,
) -> rusqlite::Result<bool> {
    if record.released.is_some() || !super::backs_up(record) {
        return Ok(false);
    }
    let Some((source, _)) = record.content.as_ref().and_then(Source::of) else {
        return Ok(false);
    };
    if matches!(present(&source, &mut HashMap::new()), Ok(true)) {
        return Ok(false);
    }
    conn.execute(
        "INSERT INTO harness_runner_bring_back(session_ref,state,used_at_ms) VALUES (?1,?2,?3)
         ON CONFLICT(session_ref) DO UPDATE SET state=excluded.state,due_at_ms=0,code=NULL,reason=NULL",
        params![reference, WAITING, sql(record.last_activity)],
    )?;
    Ok(true)
}

/// Whether the harness holds something for the chat, told from its files alone: no server
/// runs yet at the start.
fn present(source: &Source, databases: &mut Databases) -> Result<bool, crate::Error> {
    match source {
        Source::File { path } => is_there(path),
        Source::Journal { file, .. } => is_there(file),
        Source::Records {
            database, native, ..
        } => {
            let reader = match databases.entry(database.clone()) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    if !is_there(database)? {
                        return Ok(false);
                    }
                    entry.insert(crate::host_db::open_readonly(database)?)
                }
            };
            reader.read(|conn| {
                Ok(conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM session_message WHERE session_id=?1)",
                    [native],
                    |row| row.get(0),
                )?)
            })
        }
    }
}

/// Whether `path`, which a chat's record names, is there for this user. The record can be from
/// another account of this computer, whose home is closed to everybody else: what lies there is
/// no more at hand than on a lost computer.
fn is_there(path: &Path) -> Result<bool, crate::Error> {
    match path.try_exists() {
        Err(error)
            if error.kind() == std::io::ErrorKind::PermissionDenied
                && std::env::home_dir().is_some_and(|home| !path.starts_with(home)) =>
        {
            Ok(false)
        }
        found => Ok(found?),
    }
}

/// [`present`] for the chat of `record`, off the async threads.
async fn has_files(record: &SessionRecord) -> Result<Result<bool, String>, crate::Error> {
    let source = record.content.as_ref().and_then(Source::of);
    let look = move || {
        source.map_or(Ok(false), |(source, _)| {
            present(&source, &mut HashMap::new()).map_err(|error| error.to_string())
        })
    };
    Ok(tokio::task::spawn_blocking(look).await?)
}

/// The listed chats, each with what its callers are told.
pub(crate) fn waiting(store: &SqliteStore) -> Result<BTreeMap<String, Returning>, crate::Error> {
    Ok(rows(store)?
        .into_iter()
        .filter(|row| row.state != CHECK)
        .map(|row| {
            let why = row.told();
            (row.session, why)
        })
        .collect())
}

/// The chats whose data are missing here, while somebody waits for them.
pub(crate) fn awaited(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    if !has_tables(conn)? {
        return Ok(Vec::new());
    }
    conn.prepare(
        "SELECT session_ref FROM harness_runner_bring_back WHERE due_at_ms<?1 AND state<>?2",
    )?
    .query_map(params![PARKED, CHECK], |row| row.get(0))?
    .collect()
}

pub(crate) fn checking(conn: &Connection, session: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_bring_back WHERE session_ref=?1 AND state=?2)",
        params![session, CHECK],
        |row| row.get(0),
    )
}

pub(crate) fn start_checked_recovery(conn: &Connection, session: &str) -> rusqlite::Result<()> {
    let updated = conn.execute(
        "UPDATE harness_runner_bring_back SET state=?2, attempts=0, due_at_ms=0, code=NULL,
         reason=NULL WHERE session_ref=?1 AND state=?3",
        params![session, WAITING, CHECK],
    )?;
    if updated != 1 {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(())
}

pub(crate) fn forget_check(conn: &Connection, session: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM harness_runner_bring_back WHERE session_ref=?1 AND state=?2",
        params![session, CHECK],
    )?;
    Ok(())
}

/// Whether the session is in use on another computer, which now writes its stream.
pub(crate) fn is_elsewhere(conn: &Connection, session: &str) -> rusqlite::Result<bool> {
    Ok(has_tables(conn)?
        && conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_bring_back
             WHERE session_ref=?1 AND state=?2)",
            params![session, ELSEWHERE],
            |row| row.get(0),
        )?)
}

/// The chat is deleted here. If another computer has it, its row says so from now on
/// ([`PARKED`]), and the answer is whether one does.
pub(crate) fn park(conn: &Connection, session: &str) -> rusqlite::Result<bool> {
    Ok(has_tables(conn)?
        && conn.execute(
            "UPDATE harness_runner_bring_back SET due_at_ms=?2 WHERE session_ref=?1 AND state=?3",
            params![session, PARKED, ELSEWHERE],
        )? > 0)
}

/// Whether the chat was deleted here while another computer has it. The name of a chat that a
/// move froze is held by the move instead.
pub(crate) fn is_parked(conn: &Connection, session: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_bring_back
             WHERE session_ref=?1 AND {PARKED_ROW}
               AND NOT EXISTS(SELECT 1 FROM runner_move_freeze WHERE session_ref=?1))"
        ),
        [session],
        |row| row.get(0),
    )
}

/// The chats that [`is_parked`] names.
pub(crate) fn parked(store: &SqliteStore) -> Result<Vec<String>, crate::Error> {
    Ok(store.with_read(|conn| {
        conn.prepare(&format!(
            "SELECT session_ref FROM harness_runner_bring_back b WHERE {PARKED_ROW}
               AND NOT EXISTS(SELECT 1 FROM runner_move_freeze f WHERE f.session_ref=b.session_ref)"
        ))?
        .query_map([], |row| row.get(0))?
        .collect()
    })?)
}

pub(crate) fn forget(conn: &Connection, session: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM harness_runner_bring_back WHERE session_ref=?1",
        [session],
    )?;
    Ok(())
}

/// Whether the chat waits here while another computer has it, so that a move may put its own
/// copy in the place of the records here. Read in the caller's transaction, never from the
/// gate's memory. A chat that is over, or that another move or a change of its harness holds,
/// isn't one of these.
pub(crate) fn waits_elsewhere(conn: &Connection, session: &str) -> rusqlite::Result<bool> {
    let waits: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_bring_back b
           JOIN harness_runner_session s USING(session_ref)
         WHERE b.session_ref=?1 AND b.state=?2 AND b.due_at_ms<?3
           AND json_extract(s.record,'$.released') IS NULL
           AND json_extract(s.record,'$.expired_at') IS NULL
           AND NOT EXISTS(SELECT 1 FROM runner_move_freeze WHERE session_ref=?1))",
        params![session, ELSEWHERE, PARKED],
        |row| row.get(0),
    )?;
    Ok(waits && !is_left(conn, session)? && hold_at_source(conn, session)?.is_none())
}

/// Whether an arriving move finds nothing here: the chat [`waits_elsewhere`], and its harness
/// holds nothing of it where the record says.
pub(crate) fn nothing_here(conn: &Connection, session: &str) -> rusqlite::Result<bool> {
    if !waits_elsewhere(conn, session)? {
        return Ok(false);
    }
    let record: String = conn.query_row(
        "SELECT record FROM harness_runner_session WHERE session_ref=?1",
        [session],
        |row| row.get(0),
    )?;
    let record: SessionRecord = decode_record_row(conn, &record)?;
    let source = record.content.as_ref().and_then(Source::of);
    // Lack of evidence is not permission for the arrival to replace local data.
    Ok(source.is_none_or(|(source, _)| matches!(present(&source, &mut HashMap::new()), Ok(false))))
}

/// A checked chat may still have the older computer's files. Only a hold established
/// before any local writes can give an arriving cut permission to replace them.
pub(crate) fn replaceable_elsewhere(conn: &Connection, session: &str) -> rusqlite::Result<bool> {
    match held_files_since(conn, session)? {
        Some(at) => Ok(waits_elsewhere(conn, session)? && !written_since(conn, session, at)?),
        None => nothing_here(conn, session),
    }
}

pub(crate) fn held_files_since(conn: &Connection, session: &str) -> rusqlite::Result<Option<i64>> {
    conn.query_row(
        "SELECT used_at_ms FROM harness_runner_bring_back WHERE session_ref=?1 AND held_files=1",
        [session],
        |row| row.get(0),
    )
    .optional()
}

pub(crate) fn written_since(conn: &Connection, session: &str, at: i64) -> rusqlite::Result<bool> {
    // Include the restore's millisecond: a newly accepted send can share that timestamp.
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_send WHERE session_ref=?1
                        AND json_extract(record,'$.accepted_at')>=?2)
             OR EXISTS(SELECT 1 FROM harness_runner_run WHERE session_ref=?1
                        AND json_extract(record,'$.started_at')>=?2)",
        params![session, at],
        |row| row.get(0),
    )
}

/// Whether an import of the chat was started and never found whole.
pub(crate) fn importing(store: &SqliteStore, session: &str) -> Result<bool, crate::Error> {
    let state: Option<String> = store.with_read(|conn| {
        conn.query_row(
            "SELECT state FROM harness_runner_bring_back WHERE session_ref=?1",
            [session],
            |row| row.get(0),
        )
        .optional()
    })?;
    Ok(state.as_deref() == Some(IMPORTING))
}

/// An import of the chat starts now. A chat that isn't listed, because the operator restores
/// it with its store intact, is listed and closed from here on, until it is whole: after a stop
/// half way the next restore can take the half chat back, and with it all that was written
/// into it. In this run the background task leaves the chat to the operator, so it isn't due
/// soon.
pub(crate) fn begin_import(runner: &Runner, session: &str) -> Result<(), crate::Error> {
    let now = runner.now();
    runner.db().with_conn_fenced(|tx| {
        tx.execute(
            "INSERT INTO harness_runner_bring_back(session_ref, state, used_at_ms, due_at_ms)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(session_ref) DO UPDATE SET state=excluded.state",
            params![session, IMPORTING, sql(now), sql(now + LONGEST_PAUSE)],
        )
    })?;
    runner.begin_returning(session);
    Ok(())
}

/// Take the chat from the list, and let its callers in. A chat that a move brings here stays
/// on it: the move ends its wait. So does one that was deleted here meanwhile ([`park`]): its
/// row is what holds the name.
pub(crate) fn finish(
    store: &SqliteStore,
    runner: &Runner,
    session: &str,
) -> Result<(), crate::Error> {
    let done = store.with_conn_fenced(|tx| {
        if runner.is_arriving(session) {
            return Ok(false);
        }
        tx.execute(
            &format!(
                "DELETE FROM harness_runner_bring_back WHERE session_ref=?1 AND NOT ({PARKED_ROW})"
            ),
            [session],
        )?;
        Ok(!is_parked(tx, session)?)
    })?;
    if done {
        runner.returned(session);
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Row {
    session: String,
    state: String,
    used: u64,
    attempts: u32,
    due: u64,
    code: Option<String>,
    reason: Option<String>,
    chosen_folder: Option<String>,
    held_files: bool,
}

impl Row {
    /// It isn't in use elsewhere, and the backup may hold it.
    fn waits(&self) -> bool {
        [WAITING, IMPORTING].contains(&self.state.as_str())
    }

    /// No folder on this computer is known for it. The row's reason is the folder it had.
    fn needs_folder(&self) -> bool {
        self.waits() && self.code.as_deref() == Some(NEEDS_FOLDER)
    }

    /// The last try failed for a reason that doesn't pass by itself.
    fn failing(&self) -> bool {
        let code = self.code.as_deref();
        (self.waits() && !self.needs_folder() && code.is_some_and(|code| !passes(code)))
            || (self.state == CHECK
                && [Some(WRITTEN_SINCE_RESTORE), Some(FILES_UNREADABLE)].contains(&code))
            || (self.held_files
                && self.state == ELSEWHERE
                && code.is_some_and(|code| code != "stream_elsewhere" && !passes(code)))
    }

    /// What the chat's callers are told.
    fn told(&self) -> Returning {
        match self.state.as_str() {
            ELSEWHERE => Returning::Elsewhere(self.reason.clone()),
            NOT_BACKED_UP => Returning::NotBackedUp,
            _ if self.held_files => Returning::Restoring,
            _ if self.needs_folder() => {
                Returning::NeedsFolder(self.reason.clone().unwrap_or_default())
            }
            _ if self.failing() => Returning::Failing,
            _ if self.code.as_deref() == Some(STREAM_CLAIMED) => Returning::StillUsed,
            _ => Returning::Restoring,
        }
    }
}

fn rows(store: &SqliteStore) -> Result<Vec<Row>, crate::Error> {
    Ok(store.with_read(|conn| {
        conn.prepare(
            "SELECT session_ref, state, used_at_ms, attempts, due_at_ms, code, reason,
                    chosen_folder, held_files
             FROM harness_runner_bring_back WHERE due_at_ms < ?1",
        )?
        .query_map([PARKED], |row| {
            Ok(Row {
                session: row.get(0)?,
                state: row.get(1)?,
                used: row.get::<_, i64>(2)?.max(0) as u64,
                attempts: row.get(3)?,
                due: row.get::<_, i64>(4)?.max(0) as u64,
                code: row.get(5)?,
                reason: row.get(6)?,
                chosen_folder: row.get(7)?,
                held_files: row.get(8)?,
            })
        })?
        .collect()
    })?)
}

/// Where an agent's chat lives, as Agents and Projects knows it.
#[async_trait::async_trait]
pub trait Residence: Send + Sync {
    /// `agent.session_residence` for `session` of this module.
    async fn residence(&self, session: &str) -> Result<Value, DoorError>;

    /// Give a notice whenever an agent may have come to this computer or left it.
    async fn watch(&self, _changed: &Notify) -> Result<(), DoorError> {
        std::future::pending().await
    }
}

/// Whether a chat may come back on this computer now.
#[derive(Debug)]
enum Answer {
    /// From one of these streams, the best one first.
    Yes(Vec<Cursor>),
    /// Ask again after so many milliseconds.
    Later {
        code: String,
        reason: String,
        after: u64,
    },
    Elsewhere {
        code: &'static str,
        name: Option<String>,
    },
    NotBackedUp,
}

fn later(code: &str, reason: impl Into<String>, after: u64) -> Answer {
    Answer::Later {
        code: code.into(),
        reason: reason.into(),
        after,
    }
}

/// Whether the chat may come back on this computer now. The one place that decides it, for the
/// background task and for the operator's restore: a chat that goes on elsewhere must never come
/// back a second time.
///
/// An agent's chat follows its agent. After a computer is lost, its agents still live
/// there until the person brings them over, and the chat waits for that. While an agent
/// moves, the move brings the chat. Then Engram says who writes the chat's stream.
async fn may_return(
    door: &Door<dyn Transport>,
    residence: Option<&dyn Residence>,
    restorer: &Restorer,
    session: &str,
    record: &SessionRecord,
) -> Answer {
    let lives = match residence {
        Some(residence) => residence.residence(&record.session).await,
        None => Err(DoorError::new(
            "unavailable",
            "nobody can say yet where the agent lives",
        )),
    };
    match lives {
        Ok(found) => match found["state"].as_str() {
            Some("here" | "not_registered") => {}
            Some("unclaimed") if found["epoch"].as_u64() == Some(0) => {}
            Some("elsewhere") => {
                return Answer::Elsewhere {
                    code: "residence_elsewhere",
                    name: found["holder_name"].as_str().map(str::to_owned),
                }
            }
            Some("moving") => return later(MOVING, "the agent is being moved", CLAIMED),
            _ => {
                return later(
                    "residence_unknown",
                    "it isn't known yet on which computer the agent lives",
                    CLAIMED,
                )
            }
        },
        // Without an answer only an agent's own chat has to wait.
        Err(error) if super::is_agent_head(record) => {
            return later("residence_unknown", error.to_string(), CLAIMED)
        }
        Err(_) => {}
    }
    let mut streams = match restorer.streams(session) {
        Ok(streams) => streams,
        Err(refused) => return later(&refused.code, refused.message, AWAY),
    };
    while let Some(stream) = streams.first() {
        let status = match door.place(&stream.container).await {
            Ok(status) => status,
            Err(error) if error.is_unknown_operation() => {
                return later(
                    "backup_outdated",
                    "Backup and Restore is too old to say whether the chat goes on elsewhere",
                    REST,
                )
            }
            Err(error) => return later("unavailable", error.to_string(), AWAY),
        };
        return match status.place {
            Place::Free if status.in_use => later(
                STREAM_CLAIMED,
                "the computer that had the chat last still holds it",
                CLAIMED,
            ),
            Place::ThisComputer | Place::Free => Answer::Yes(streams),
            Place::AnotherComputer | Place::MovedAway => Answer::Elsewhere {
                code: "stream_elsewhere",
                name: status.computer_name,
            },
            Place::None => {
                streams.remove(0);
                continue;
            }
            Place::Unavailable => later("unavailable", "the backup can't be reached", AWAY),
        };
    }
    Answer::NotBackedUp
}

/// [`may_return`] for a waiting chat that the operator wants back now: the refusal if it may
/// not. A chat of which the backup holds nothing goes on to the restore, which says so.
pub(super) async fn check_may_return(
    restorer: &Restorer,
    session: &str,
    record: &SessionRecord,
) -> Result<(), (String, String)> {
    let residence = restorer.residence.get().map(|residence| residence.as_ref());
    match may_return(&restorer.door, residence, restorer, session, record).await {
        Answer::Yes(_) | Answer::NotBackedUp => Ok(()),
        Answer::Later { code, reason, .. } => Err((code, reason)),
        Answer::Elsewhere { name, .. } => {
            let elsewhere = Frozen::Returning(Returning::Elsewhere(name));
            Err((elsewhere.code().to_owned(), elsewhere.to_string()))
        }
    }
}

/// Whether the try only has to wait until something is there again.
fn passes(code: &str) -> bool {
    code.starts_with(RESIDENCE)
        || [
            "unavailable",
            "busy",
            "lease_acquiring",
            "lease_unavailable",
            STREAM_CLAIMED,
            "opencode2_unavailable",
            "opencode2_import_collision",
            crate::agent_data::freeze::CODE,
        ]
        .contains(&code)
}

/// What health says about the listed chats.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Status {
    /// Names each chat that couldn't be brought back, unless something is only away.
    pub failed: Option<String>,
    pub chats: Value,
}

pub struct Service {
    task: tokio::task::JoinHandle<()>,
    pub status: Arc<Mutex<Status>>,
}

impl Drop for Service {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Service {
    /// Start once the hosts run. A thaw can list another chat after the first work is done.
    pub fn start(
        store: Arc<SqliteStore>,
        door: Arc<dyn Transport>,
        residence: Arc<dyn Residence>,
        restorer: Arc<Restorer>,
        runner: &Arc<Runner>,
    ) -> Self {
        let worker = Worker::new(store, door, residence, restorer, runner);
        let status = worker.status.clone();
        let asked = runner.returning_wake();
        Self {
            task: tokio::spawn(async move {
                tokio::select! {
                    _ = worker.run(&asked) => {}
                    _ = worker.watch() => {}
                }
            }),
            status,
        }
    }

    #[cfg(feature = "test-seams")]
    pub async fn check_one_for_test(
        store: Arc<SqliteStore>,
        door: Arc<dyn Transport>,
        residence: Arc<dyn Residence>,
        restorer: Arc<Restorer>,
        runner: &Arc<Runner>,
    ) -> Status {
        let worker = Worker::new(store, door, residence, restorer, runner);
        for _ in 0..200 {
            assert_eq!(worker.step().await.unwrap(), Some(0));
            let rows = rows(&worker.store).unwrap();
            worker.report(&rows);
            let Some(row) = rows.iter().find(|row| row.state == CHECK) else {
                break;
            };
            if let Some(code) = &row.code {
                eprintln!("RESTORE_CHECK_WAITS {code}: {:?}", row.reason);
                break;
            }
            // A chat with a running program can be at work at this moment, and the check then
            // takes a pause. The test doesn't wait it out.
            tokio::time::sleep(Duration::from_millis(50)).await;
            let again = worker.store.with_conn_fenced(|tx| {
                tx.execute("UPDATE harness_runner_bring_back SET due_at_ms=0", [])
            });
            again.unwrap();
        }
        let status = worker.status.lock().unwrap().clone();
        status
    }
}

struct Worker {
    store: Arc<SqliteStore>,
    door: Door<dyn Transport>,
    residence: Arc<dyn Residence>,
    restorer: Arc<Restorer>,
    runner: Weak<Runner>,
    status: Arc<Mutex<Status>>,
    /// When each chat was tried last in this run.
    tried: Mutex<HashMap<String, tokio::time::Instant>>,
    /// An agent may have come here since the last look.
    moved: AtomicBool,
    changed: Notify,
}

impl Worker {
    fn new(
        store: Arc<SqliteStore>,
        door: Arc<dyn Transport>,
        residence: Arc<dyn Residence>,
        restorer: Arc<Restorer>,
        runner: &Arc<Runner>,
    ) -> Self {
        // The operator's restore of a waiting chat asks it too whether the chat may come back.
        let _ = restorer.residence.set(residence.clone());
        Self {
            store,
            door: Door::new(door),
            residence,
            restorer,
            runner: Arc::downgrade(runner),
            status: Arc::default(),
            tried: Mutex::default(),
            moved: AtomicBool::new(false),
            changed: Notify::new(),
        }
    }

    async fn run(&self, asked: &Notify) {
        loop {
            let pause = match self.step().await {
                Ok(Some(0)) => {
                    tokio::task::yield_now().await;
                    continue;
                }
                Ok(Some(pause)) => pause,
                Ok(None) => {
                    asked.notified().await;
                    continue;
                }
                Err(error) => {
                    tracing::warn!(target: "agent_streams", %error, "the chats to bring back can't be read");
                    AWAY
                }
            };
            tokio::select! {
                _ = asked.notified() => {}
                _ = self.changed.notified() => self.moved.store(true, Ordering::Relaxed),
                _ = tokio::time::sleep(Duration::from_millis(pause)) => {}
            }
        }
    }

    /// Hear of agents that come to this computer, while a chat waits for that. The folder of a
    /// chat may be known then, too.
    async fn watch(&self) {
        loop {
            let asks = |row: &Row| {
                let code = row.code.as_deref();
                row.state == CHECK
                    || row.held_files
                    || row.needs_folder()
                    || code.is_some_and(|code| code.starts_with(RESIDENCE))
            };
            if rows(&self.store).is_ok_and(|rows| rows.iter().any(asks)) {
                if let Err(error) = self.residence.watch(&self.changed).await {
                    tracing::debug!(target: "agent_streams", %error, "the watch for agents that come here ended");
                }
            }
            tokio::time::sleep(Duration::from_millis(AWAY)).await;
        }
    }

    /// Take the next chat. Answers how long to wait before another can be taken, `None` when
    /// no chat is listed.
    async fn step(&self) -> Result<Option<u64>, crate::Error> {
        let Some(runner) = self.runner.upgrade() else {
            return Ok(None);
        };
        if self.moved.swap(false, Ordering::Relaxed) {
            self.store.with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE harness_runner_bring_back SET due_at_ms=0
                     WHERE (code GLOB ?1 OR code=?3 OR state=?4 OR held_files=1) AND due_at_ms < ?2",
                    params![format!("{RESIDENCE}*"), PARKED, NEEDS_FOLDER, CHECK],
                )
            })?;
        }
        let rows = rows(&self.store)?;
        self.report(&rows);
        if rows.is_empty() {
            return Ok(None);
        }
        let now = runner.now();
        let asked = runner.returning_asked();
        let place = |row: &Row| asked.iter().position(|asked| *asked == row.session);
        let next = rows
            .iter()
            .filter(|row| !runner.is_arriving(&row.session))
            .filter(|row| row.due <= now || (place(row).is_some() && self.rested(row)))
            .min_by_key(|row| {
                (
                    place(row).unwrap_or(usize::MAX),
                    std::cmp::Reverse(row.used),
                )
            });
        let Some(row) = next else {
            let due = rows
                .iter()
                .map(|row| match runner.is_arriving(&row.session) {
                    // The move brings the data, or gives the chat back to this list.
                    true => AWAY,
                    false => row.due.saturating_sub(now),
                })
                .min();
            let hurry = (!asked.is_empty()).then_some(HURRY.as_millis() as u64);
            return Ok(due.into_iter().chain(hurry).min().map(|pause| pause.max(1)));
        };
        self.tried
            .lock()
            .unwrap()
            .insert(row.session.clone(), tokio::time::Instant::now());
        runner.returning_taken(&row.session);
        self.visit(&runner, row, now).await?;
        Ok(Some(0))
    }

    /// Whether the chat may be tried again because somebody asks for it. To look for the
    /// folder of one that has none costs little.
    fn rested(&self, row: &Row) -> bool {
        let tried = self.tried.lock().unwrap();
        row.needs_folder()
            || tried
                .get(&row.session)
                .is_none_or(|at| at.elapsed() >= HURRY)
    }

    async fn visit(&self, runner: &Runner, row: &Row, now: u64) -> Result<(), crate::Error> {
        let session = &row.session;
        let Some(record) = runner.session(session).map_err(|why| why.message)? else {
            return self.unwanted(runner, row);
        };
        match runner.still_wanted(session, &record) {
            Wanted::Yes => {}
            Wanted::AskAgain(at) => return self.put_off(runner, row, at.max(now + 1)),
            Wanted::No => return self.unwanted(runner, row),
        }
        let closed = match runner.moves(session) {
            None => None,
            Some(Frozen::Closed(_)) if row.state == CHECK => {
                let closed = self.store.with_read(|conn| cuts::closed(conn, session))?;
                if closed.is_none() {
                    return self.put_off(runner, row, now + AWAY);
                }
                closed
            }
            // It went to another computer, which its own record says.
            Some(Frozen::Closed(_)) => return self.unwanted(runner, row),
            // A move or a restore out of the archive goes on, and brings the data itself.
            Some(_) => return self.put_off(runner, row, now + AWAY),
        };
        if self
            .store
            .with_read(|conn| harness_move_holds(conn, session))?
        {
            return self.unwanted(runner, row);
        }
        if crate::agent_data::receive::handoff::fenced(&self.store, session, true)? {
            return self.put_off(runner, row, now + AWAY);
        }
        if row.state == CHECK {
            return self.check(runner, row, now, &record, closed).await;
        }
        if row.held_files {
            return self.recover_held(runner, row, now, &record).await;
        }
        self.recover(runner, row, now, &record, None).await
    }

    async fn recover(
        &self,
        runner: &Runner,
        row: &Row,
        now: u64,
        record: &SessionRecord,
        answer: Option<Answer>,
    ) -> Result<(), crate::Error> {
        let session = &row.session;
        let there = match has_files(record).await? {
            Ok(there) => there,
            Err(why) => {
                return self.failed(
                    runner,
                    row.clone(),
                    now,
                    Refused::new(FILES_UNREADABLE, why),
                )
            }
        };
        if there && row.state != IMPORTING {
            // Somebody else brought it back, the start couldn't read its host's files, or a
            // stop came before its messages were taken in.
            return match self.restorer.settle(session).await {
                Ok(()) => finish(&self.store, runner, session),
                Err(_) if runner.is_arriving(session) => Ok(()),
                Err(refused) => self.failed(runner, row.clone(), now, refused),
            };
        }
        let mut next = row.clone();
        let residence = Some(self.residence.as_ref());
        let answer = match answer {
            Some(answer) => answer,
            None => may_return(&self.door, residence, &self.restorer, session, record).await,
        };
        let streams = match answer {
            Answer::Yes(streams) => streams,
            Answer::Later {
                code,
                reason,
                after,
            } => {
                next.due = now + after;
                if next.state == ELSEWHERE && code == MOVING {
                    // Its agent is under way, perhaps to this computer. Until it is here the
                    // chat is as much elsewhere as before, and the move must find it so.
                    next.code = Some(code);
                    return self.save(runner, &next).map(drop);
                }
                if row.code.as_ref() != Some(&code) {
                    tracing::info!(target: "agent_streams", %session, %code, why = %reason,
                        "a chat from the backup has to wait");
                }
                (next.code, next.reason) = (Some(code), Some(reason));
                if next.state == ELSEWHERE {
                    next.state = WAITING.into();
                }
                if self.save(runner, &next)? {
                    runner.set_returning(session, next.told());
                }
                return Ok(());
            }
            Answer::Elsewhere { code, name } => {
                if row.state != ELSEWHERE {
                    tracing::info!(target: "agent_streams", %session, computer = name.as_deref(),
                        "a chat isn't brought back: it is in use on another computer");
                }
                next.state = ELSEWHERE.into();
                next.due = now + REST;
                (next.code, next.reason) = (Some(code.into()), name.clone());
                if self.save(runner, &next)? {
                    runner.set_returning(session, Returning::Elsewhere(name));
                }
                return Ok(());
            }
            Answer::NotBackedUp => return self.not_backed_up(runner, next, now),
        };
        // A move that brings the chat may have begun since the question was asked. Saved as one
        // that is being brought back, the chat takes no move until the next answer.
        if next.state == ELSEWHERE {
            next.state = WAITING.into();
            if !self.save(runner, &next)? {
                return Ok(());
            }
        }
        match self.restorer.place(session).await {
            Ok(Placed::Here) => {}
            Ok(Placed::NoFolder(folder)) => {
                if !row.needs_folder() {
                    tracing::info!(target: "agent_streams", %session, %folder,
                        "a chat waits until its folder is chosen on this computer");
                }
                next.due = now + FOLDER;
                (next.code, next.reason) = (Some(NEEDS_FOLDER.into()), Some(folder));
                if self.save(runner, &next)? {
                    runner.set_returning(session, next.told());
                }
                return Ok(());
            }
            Err(_) if runner.is_arriving(session) => return Ok(()),
            Err(refused) => return self.failed(runner, next, now, refused),
        }
        runner.set_returning(session, Returning::Restoring);
        let brought = match self.restorer.bring_back(&streams).await {
            Ok(()) => self.restorer.settle(session).await,
            refused => refused,
        };
        match brought {
            Ok(()) => finish(&self.store, runner, session),
            Err(refused) if refused.nothing_backed_up => self.not_backed_up(runner, next, now),
            // It was deleted while Engram was asked.
            Err(refused) if refused.code == CHAT_DELETED => self.unwanted(runner, &next),
            // A move that brings the chat has begun: its data are the ones that count.
            Err(_) if runner.is_arriving(session) => Ok(()),
            Err(refused) => self.failed(runner, next, now, refused),
        }
    }

    async fn check(
        &self,
        runner: &Runner,
        row: &Row,
        now: u64,
        record: &SessionRecord,
        closed: Option<Closed>,
    ) -> Result<(), crate::Error> {
        let session = &row.session;
        let residence = Some(self.residence.as_ref());
        let answer = may_return(&self.door, residence, &self.restorer, session, record).await;
        match (answer, closed) {
            (answer @ (Answer::Yes(_) | Answer::NotBackedUp), Some(closed)) => {
                if !runner.reopen_from_backup(session, &closed)? {
                    return self.put_off(runner, row, now + AWAY);
                }
                let next = Row {
                    state: WAITING.into(),
                    attempts: 0,
                    code: None,
                    reason: None,
                    ..row.clone()
                };
                self.recover(runner, &next, now, record, Some(answer)).await
            }
            (answer @ (Answer::Yes(_) | Answer::NotBackedUp), None) => {
                match has_files(record).await? {
                    Ok(true) => self.finish_check(runner, session),
                    // The start couldn't tell, or the files went since. Taken off the list now,
                    // the chat would never come back: only a restored store makes this list.
                    Ok(false) => {
                        if !runner.close_until_back(session)? {
                            return self.put_off(runner, row, now + AWAY);
                        }
                        let next = Row {
                            state: WAITING.into(),
                            attempts: 0,
                            code: None,
                            reason: None,
                            ..row.clone()
                        };
                        self.recover(runner, &next, now, record, Some(answer)).await
                    }
                    Err(why) => {
                        let next = Row {
                            due: now + retry_pause(row.attempts),
                            attempts: row.attempts.saturating_add(1),
                            code: Some(FILES_UNREADABLE.into()),
                            reason: Some(why),
                            ..row.clone()
                        };
                        self.save(runner, &next).map(drop)
                    }
                }
            }
            (Answer::Elsewhere { .. }, Some(_)) => self.finish_check(runner, session),
            (Answer::Later { code, reason, .. }, _) => {
                let keep_failure = row.code.as_deref() == Some(WRITTEN_SINCE_RESTORE);
                let next = Row {
                    due: now + retry_pause(row.attempts),
                    attempts: row.attempts.saturating_add(1),
                    code: if keep_failure {
                        row.code.clone()
                    } else {
                        Some(code)
                    },
                    reason: if keep_failure {
                        row.reason.clone()
                    } else {
                        Some(reason)
                    },
                    ..row.clone()
                };
                self.save(runner, &next).map(drop)
            }
            (Answer::Elsewhere { code, name }, None) => {
                self.hold_checked(runner, row, now, code, name)
            }
        }
    }

    async fn recover_held(
        &self,
        runner: &Runner,
        row: &Row,
        now: u64,
        record: &SessionRecord,
    ) -> Result<(), crate::Error> {
        let session = &row.session;
        let answer = may_return(
            &self.door,
            Some(self.residence.as_ref()),
            &self.restorer,
            session,
            record,
        )
        .await;
        let mut next = row.clone();
        let streams = match answer {
            Answer::Later { .. } if row.state == IMPORTING => {
                return self.put_off(runner, row, now + retry_pause(row.attempts));
            }
            Answer::Later { .. } => {
                next.state = ELSEWHERE.into();
                next.due = now + retry_pause(row.attempts);
                next.attempts = row.attempts.saturating_add(1);
                if self.save(runner, &next)? {
                    runner.set_returning(session, next.told());
                }
                return Ok(());
            }
            Answer::Elsewhere { code, name } => {
                next.state = ELSEWHERE.into();
                next.due = now + REST;
                (next.code, next.reason) = (Some(code.into()), name);
                if self.save(runner, &next)? {
                    runner.set_returning(session, next.told());
                }
                return Ok(());
            }
            Answer::NotBackedUp => None,
            Answer::Yes(streams) => streams.into_iter().next(),
        };
        let result = if let Some(cursor) = streams {
            if next.state != IMPORTING {
                next.state = WAITING.into();
                if !self.save(runner, &next)? {
                    return Ok(());
                }
            }
            runner.set_returning(session, Returning::Restoring);
            match self.restorer.replace_held(runner, &cursor).await {
                Ok(()) => runner.settle_return(session).await,
                error => error,
            }
        } else {
            Err((
                "held_stream_missing".into(),
                "the backup has no stream for the held chat".into(),
            ))
        };
        match result {
            Ok(()) => {
                finish(&self.store, runner, session)?;
                forget_spool(runner, session);
            }
            Err(_) if runner.is_arriving(session) => {}
            Err((code, message)) => {
                next.state = if importing(&self.store, session)? {
                    IMPORTING
                } else {
                    ELSEWHERE
                }
                .into();
                next.due = now + retry_pause(row.attempts);
                next.attempts = row.attempts.saturating_add(1);
                if self.save_held_failure(runner, &mut next, &code)?
                    && row.code.as_deref() != Some(&code)
                {
                    tracing::warn!(target: "agent_streams", %session, %code, %message, "the held chat couldn't be replaced from its backup");
                }
            }
        }
        Ok(())
    }

    fn save_held_failure(
        &self,
        runner: &Runner,
        row: &mut Row,
        code: &str,
    ) -> Result<bool, crate::Error> {
        row.code = Some(code.into());
        let saved = self.save(runner, row)?;
        if saved {
            runner.set_returning(&row.session, row.told());
        }
        Ok(saved)
    }

    fn hold_checked(
        &self,
        runner: &Runner,
        row: &Row,
        now: u64,
        code: &str,
        name: Option<String>,
    ) -> Result<(), crate::Error> {
        let session = &row.session;
        let gate = &runner.store.cuts.gate;
        let mut held = false;
        let mut written = false;
        let saved = self.store.with_conn_fenced(|tx| {
            if runner.is_arriving(session) || !checking(tx, session)? {
                return Ok(());
            }
            if written_since(tx, session, sql(row.used))? {
                let why = "this computer accepted work for the chat after the store was restored";
                tx.execute(
                    "UPDATE harness_runner_bring_back SET due_at_ms=?2, attempts=attempts+1,
                     code=?3, reason=?4 WHERE session_ref=?1",
                    params![
                        session,
                        sql(now + retry_pause(row.attempts)),
                        WRITTEN_SINCE_RESTORE,
                        why
                    ],
                )?;
                written = true;
            } else if gate.hold_for_restore(session, Returning::Elsewhere(name.clone())) {
                held = true;
                tx.execute(
                    "UPDATE harness_runner_bring_back SET state=?2, due_at_ms=?3,
                     code=?4, reason=?5, held_files=1 WHERE session_ref=?1",
                    params![session, ELSEWHERE, sql(now + REST), code, name],
                )?;
            } else {
                // A send may be in flight but not yet recorded. Let it finish before deciding.
                tx.execute(
                    "UPDATE harness_runner_bring_back SET due_at_ms=?2 WHERE session_ref=?1",
                    params![session, sql(now + AWAY)],
                )?;
            }
            Ok(())
        });
        if let Err(error) = saved {
            if held {
                gate.returned(session);
            }
            return Err(error.into());
        }
        if held {
            runner.set_returning(session, Returning::Elsewhere(name));
        }
        if written && row.code.as_deref() != Some(WRITTEN_SINCE_RESTORE) {
            tracing::warn!(target: "agent_streams", %session, "the restored chat was used here before its residence was checked; its files won't be replaced");
        }
        Ok(())
    }

    fn finish_check(&self, runner: &Runner, session: &str) -> Result<(), crate::Error> {
        self.store.with_conn_fenced(|tx| {
            if !runner.is_arriving(session) {
                forget_check(tx, session)?;
            }
            Ok(())
        })?;
        Ok(())
    }

    /// A try failed. The chat stays on the list and is tried again.
    fn failed(
        &self,
        runner: &Runner,
        mut row: Row,
        now: u64,
        refused: Refused,
    ) -> Result<(), crate::Error> {
        // The import may have begun since the row was read.
        if row.state == NOT_BACKED_UP || row.state == ELSEWHERE {
            row.state = WAITING.into();
        } else if importing(&self.store, &row.session)? {
            row.state = IMPORTING.into();
        }
        let pause = if passes(&refused.code) {
            AWAY
        } else {
            retry_pause(row.attempts)
        };
        row.attempts = row.attempts.saturating_add(1);
        row.due = now + pause;
        tracing::warn!(target: "agent_streams", session = %row.session, code = %refused.code,
            why = %refused.message, pause_ms = pause, "a chat couldn't be brought back from the backup yet");
        (row.code, row.reason) = (Some(refused.code), Some(refused.message));
        if self.save(runner, &row)? {
            runner.set_returning(&row.session, row.told());
        }
        Ok(())
    }

    /// The backup may get them yet, so it is asked again at each rest: this computer wasn't
    /// signed in to it, say, or the old one had not sent them.
    fn not_backed_up(&self, runner: &Runner, mut row: Row, now: u64) -> Result<(), crate::Error> {
        if row.state != NOT_BACKED_UP {
            tracing::warn!(target: "agent_streams", session = %row.session,
                "a chat's data are missing, and the backup doesn't hold them");
        }
        row.state = NOT_BACKED_UP.into();
        row.due = now + REST;
        (row.code, row.reason) = (None, None);
        if self.save(runner, &row)? {
            runner.set_returning(&row.session, Returning::NotBackedUp);
        }
        Ok(())
    }

    /// The chat is over, so nothing is brought back.
    fn unwanted(&self, runner: &Runner, row: &Row) -> Result<(), crate::Error> {
        if row.state == CHECK {
            return self.finish_check(runner, &row.session);
        }
        if row.state != ELSEWHERE {
            return finish(&self.store, runner, &row.session);
        }
        let parked = self.store.with_conn_fenced(|tx| {
            if runner.is_arriving(&row.session) {
                return Ok(false);
            }
            park(tx, &row.session)
        })?;
        if parked {
            runner.deleted_elsewhere(&row.session);
        }
        Ok(())
    }

    fn put_off(&self, runner: &Runner, row: &Row, due: u64) -> Result<(), crate::Error> {
        self.save(runner, &Row { due, ..row.clone() }).map(drop)
    }

    /// Answers whether the row was written. The row of a chat that a move brings here isn't, and
    /// neither is that of one that was deleted here: what was read or asked about the chat
    /// before no longer counts.
    fn save(&self, runner: &Runner, row: &Row) -> Result<bool, crate::Error> {
        Ok(self.store.with_conn_fenced(|tx| {
            if runner.is_arriving(&row.session) {
                return Ok(false);
            }
            let written = tx.execute(
                &format!(
                    "UPDATE harness_runner_bring_back SET state=?2, attempts=?3, due_at_ms=?4,
                     code=?5, reason=?6 WHERE session_ref=?1 AND NOT ({PARKED_ROW})
                     AND chosen_folder IS ?7 AND (state=?8)=(?2=?8)"
                ),
                params![
                    row.session,
                    row.state,
                    row.attempts,
                    sql(row.due),
                    row.code,
                    row.reason,
                    row.chosen_folder,
                    CHECK,
                ],
            )?;
            Ok(written == 1)
        })?)
    }

    fn report(&self, rows: &[Row]) {
        let failed: Vec<String> = rows
            .iter()
            .filter(|row| row.failing())
            .filter_map(|row| {
                let code = row.code.as_deref()?;
                // A failed replacement still needs the computer's name for refusals.
                // Explain the failure here without replacing that name in the row.
                let why = match code {
                    super::restore::held::INCOMPLETE => {
                        "the backup does not contain a verified copy of the local history"
                    }
                    super::restore::held::JOURNAL_UNREADABLE => {
                        "the local journal could not be read for comparison"
                    }
                    super::restore::held::BILLING_UNVERIFIED => {
                        "the chat's existing billing identity or cutoff could not be verified"
                    }
                    _ => row.reason.as_deref().unwrap_or_default(),
                };
                Some(format!("{} ({code}: {why})", row.session))
            })
            .collect();
        let elsewhere: Vec<Value> = rows
            .iter()
            .filter(|row| row.state == ELSEWHERE)
            .map(|row| json!({"session": row.session, "computer": row.reason}))
            .collect();
        let lost: Vec<&str> = rows
            .iter()
            .filter(|row| row.state == NOT_BACKED_UP)
            .map(|row| row.session.as_str())
            .collect();
        let status = Status {
            failed: (!failed.is_empty())
                .then(|| format!("not back from the backup yet: {}", failed.join("; "))),
            chats: json!({
                "waiting": rows.iter().filter(|row| row.waits() && !row.needs_folder()).count(),
                "checking": rows.iter().filter(|row| row.state == CHECK).count(),
                "needs_folder": rows.iter().filter(|row| row.needs_folder()).count(),
                "in_use_elsewhere": elsewhere, "not_backed_up": lost}),
        };
        *self.status.lock().unwrap_or_else(|p| p.into_inner()) = status;
    }
}

fn retry_pause(attempts: u32) -> u64 {
    FIRST_PAUSE
        .saturating_mul(1 << attempts.min(20))
        .min(LONGEST_PAUSE)
}
