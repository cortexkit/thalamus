//! Which sealed part holds a chat's closed messages, and up to which message.
//!
//! A chat keeps one part while it stays in this module, whatever harness runs it: each
//! session of the chat names the same part and the numbers it wrote there. The files of the
//! part are only trusted up to the end of the kept reference: a message counts as sealed once
//! it was read back from them and compared with the harness's own copy. What the files hold
//! after it, left by a crash, is compared again or cut off.

use super::{params, OptionalExtension, Tx};
use crate::sqlite_integer::{read_u64, sql_i64};
use thalamus_harness_archive::{SealedPart, SealedThrough, REPLACED_KEPT_MS};

pub(crate) mod carried;

#[cfg(test)]
mod tests;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ClosedPart {
    /// The sealed session's name in the archive folder.
    pub part: String,
    /// The number of its first message, and the highest `§N§` number given before it.
    pub first: u64,
    pub tag_before: u64,
    /// The part with its last sealed message, as every module opens it. `None` while nothing
    /// is sealed.
    pub reference: Option<SealedPart>,
    /// Why the files can't be used. Such a part is never written again.
    pub damaged: Option<String>,
}

impl ClosedPart {
    /// The last sealed message.
    pub fn through(&self) -> Option<&SealedThrough> {
        self.reference.as_ref().map(|part| &part.through)
    }
}

/// What one session knows of its chat's closed messages.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ClosedSession {
    pub part: ClosedPart,
    /// The numbers of the first message that this session wrote, and of its last one once the
    /// chat left it.
    pub first: u64,
    pub last: Option<u64>,
    /// The last message before the most recent change of harness, 0 before the first one. The
    /// other side of that change relies on the messages up to it, so an undo stops there.
    pub undo_floor: u64,
    /// The parts before this module's own, oldest first, as the change of harness gave them.
    pub earlier: Vec<SealedPart>,
    /// The parts up to the border, as the last change of harness gave them. The parts this
    /// session names at the next change must start with them.
    pub given: Vec<SealedPart>,
}

impl ClosedSession {
    /// Whether other sessions or parts hold messages of this chat, so that this session
    /// alone no longer has all of it.
    pub fn spans(&self) -> bool {
        self.first > 1 || !self.earlier.is_empty()
    }
}

/// Another change came first. The caller reads the part again.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Moved;

const PART: &str = "p.part,p.first,p.tag_before,p.reference,p.damaged";

fn json<T: serde::de::DeserializeOwned>(at: usize, text: &str) -> rusqlite::Result<T> {
    serde_json::from_str(text).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(at, rusqlite::types::Type::Text, Box::new(error))
    })
}

fn text<T: serde::Serialize>(value: &T) -> rusqlite::Result<String> {
    serde_json::to_string(value)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

fn part(row: &rusqlite::Row<'_>) -> rusqlite::Result<ClosedPart> {
    Ok(ClosedPart {
        part: row.get(0)?,
        first: read_u64(row, 1)?,
        tag_before: read_u64(row, 2)?,
        reference: row
            .get::<_, Option<String>>(3)?
            .map(|text| json(3, &text))
            .transpose()?,
        damaged: row.get(4)?,
    })
}

impl Tx<'_> {
    /// This session's place in its chat's closed history; `None` before anything was sealed
    /// and for a chat that never changed its harness.
    pub(crate) fn closed_session(&self) -> rusqlite::Result<Option<ClosedSession>> {
        self.tx
            .prepare_cached(&format!(
                "SELECT {PART},s.first,s.last,s.undo_floor,s.earlier,s.given
                 FROM harness_runner_closed_session s
                 JOIN harness_runner_closed_part p ON p.part=s.part WHERE s.session_ref=?1"
            ))?
            .query_row(params![self.session_ref], |row| {
                Ok(ClosedSession {
                    part: part(row)?,
                    first: read_u64(row, 5)?,
                    last: row
                        .get::<_, Option<i64>>(6)?
                        .map(|_| read_u64(row, 6))
                        .transpose()?,
                    undo_floor: read_u64(row, 7)?,
                    earlier: json(8, &row.get::<_, String>(8)?)?,
                    given: row
                        .get::<_, Option<String>>(9)?
                        .map(|text| json(9, &text))
                        .transpose()?
                        .unwrap_or_default(),
                })
            })
            .optional()
    }

    /// Give this session the new, empty part `name`, which starts at message `first`. A chat
    /// that came from another module names that module's parts in `earlier`; its closed
    /// history then ends at the message before `first`, which is also where an undo stops.
    pub(crate) fn start_closed_part(
        &self,
        name: &str,
        first: u64,
        tag_before: u64,
        earlier: &[SealedPart],
        now: u64,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT INTO harness_runner_closed_part(part,first,tag_before,changed_at)
             VALUES(?1,?2,?3,?4)",
            params![name, sql_i64(first)?, sql_i64(tag_before)?, sql_i64(now)?],
        )?;
        self.join_closed_part(name, first, first.saturating_sub(1), earlier, earlier)
    }

    /// Continue part `name` of the session that this chat leaves. This session's own messages
    /// start at `first`; an undo stops at `undo_floor`. `given` is the list of parts that the
    /// change of harness named.
    pub(crate) fn join_closed_part(
        &self,
        name: &str,
        first: u64,
        undo_floor: u64,
        earlier: &[SealedPart],
        given: &[SealedPart],
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT INTO harness_runner_closed_session(session_ref,part,first,undo_floor,earlier,given)
             VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                self.session_ref,
                name,
                sql_i64(first)?,
                sql_i64(undo_floor)?,
                text(&earlier)?,
                (!given.is_empty()).then(|| text(&given)).transpose()?
            ],
        )?;
        Ok(())
    }

    /// The part's files now hold the messages up to `to`, each compared with the harness's
    /// copy, or were cut back to it. `from` is the end the caller started from.
    pub(crate) fn move_closed_through(
        &self,
        name: &str,
        from: Option<&SealedPart>,
        to: &SealedPart,
        now: u64,
    ) -> rusqlite::Result<Result<(), Moved>> {
        let changed = self.tx.execute(
            "UPDATE harness_runner_closed_part
             SET reference=?3,changed_at=?4,collect_at=COALESCE(collect_at,?5)
             WHERE part=?1 AND reference IS ?2 AND damaged IS NULL",
            params![
                name,
                from.map(|from| text(&from)).transpose()?,
                text(&to)?,
                sql_i64(now)?,
                sql_i64(now.saturating_add(REPLACED_KEPT_MS))?
            ],
        )?;
        Ok(if changed == 1 { Ok(()) } else { Err(Moved) })
    }

    /// Forget part `name`, whose files are deleted, and this session's place in it. Only a
    /// part that no other session or module relies on is given up ([`ClosedSession::spans`]).
    pub(crate) fn drop_closed_part(&self, name: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_closed_session WHERE session_ref=?1 AND part=?2",
            params![self.session_ref, name],
        )?;
        self.tx.execute(
            "DELETE FROM harness_runner_closed_part WHERE part=?1
             AND NOT EXISTS(SELECT 1 FROM harness_runner_closed_session WHERE part=?1)",
            params![name],
        )?;
        Ok(())
    }

    /// The part's files can't be used, for `reason`. The first reason stays.
    pub(crate) fn damage_closed_part(
        &self,
        name: &str,
        reason: &str,
        now: u64,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "UPDATE harness_runner_closed_part SET damaged=COALESCE(damaged,?2),changed_at=?3
             WHERE part=?1",
            params![name, reason, sql_i64(now)?],
        )?;
        Ok(())
    }

    /// Every session whose messages part `name` can hold, in the order of their messages.
    pub(crate) fn closed_part_sessions(&self, name: &str) -> rusqlite::Result<Vec<String>> {
        self.tx
            .prepare_cached(
                "SELECT session_ref FROM harness_runner_closed_session WHERE part=?1
                 ORDER BY first,last IS NULL,session_ref",
            )?
            .query_map(params![name], |row| row.get(0))?
            .collect()
    }

    /// Whether nothing but this session names its part `part`: no other session holds messages
    /// in it or names it as an earlier part of its chat, and it didn't come here for a session
    /// that is still to arrive.
    pub(crate) fn closed_part_is_only_ours(&self, part: &ClosedPart) -> rusqlite::Result<bool> {
        if self.closed_part_sessions(&part.part)? != [self.session_ref] {
            return Ok(false);
        }
        let Some(reference) = &part.reference else {
            return Ok(true);
        };
        let earlier: bool = self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_closed_session s, json_each(s.earlier) e
             WHERE s.session_ref<>?1 AND json_extract(e.value,'$.store')=?2
               AND json_extract(e.value,'$.locator')=?3)",
            params![self.session_ref, reference.store, reference.locator],
            |row| row.get(0),
        )?;
        let container = crate::agent_data::parts::container(&reference.locator);
        let awaited = crate::agent_data::parts::arrived_last(self.tx, &container)?
            .is_some_and(|arrived| arrived.awaits_writer);
        Ok(!earlier && !awaited)
    }

    /// The part that other modules name by `locator`, whichever sessions hold messages in it.
    /// `None` also for one of which nothing is sealed, because nobody can name that.
    pub(crate) fn closed_part_at(&self, locator: &str) -> rusqlite::Result<Option<ClosedPart>> {
        self.tx
            .prepare_cached(&format!(
                "SELECT {PART} FROM harness_runner_closed_part p
                 WHERE json_extract(p.reference,'$.locator')=?1"
            ))?
            .query_row(params![locator], part)
            .optional()
    }
}

/// The chat went on in another session; `last` is the last message that `session_ref` wrote.
pub(crate) fn leave(
    conn: &rusqlite::Connection,
    session_ref: &str,
    last: u64,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE harness_runner_closed_session SET last=?2 WHERE session_ref=?1 AND last IS NULL",
        params![session_ref, sql_i64(last)?],
    )?;
    Ok(())
}

/// A restored source continues writing the same part instead of handing it off.
pub(crate) fn reopen(conn: &rusqlite::Connection, reference: &str) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE harness_runner_closed_session SET last=NULL WHERE session_ref=?1",
        [reference],
    )?;
    Ok(())
}

/// A later local session could have extended the old part. Give the reopened
/// source a new part without changing what existing references to the old one read.
pub(crate) fn start_after_restore(
    source: &Tx<'_>,
    earlier: &[SealedPart],
    now: u64,
) -> rusqlite::Result<()> {
    source.tx.execute(
        "DELETE FROM harness_runner_closed_session WHERE session_ref=?1",
        [source.session_ref],
    )?;
    if let Some(last) = earlier.last() {
        let name = format!("part_{}", uuid::Uuid::new_v4().simple());
        source.start_closed_part(
            &name,
            last.through.ordinal + 1,
            last.through.tag_checkpoint,
            earlier,
            now,
        )?;
    }
    Ok(())
}

impl super::Store {
    /// The parts with files that a seal step replaced and that can be deleted at `now`.
    pub(crate) fn collectable_parts(&self, now: u64) -> Result<Vec<String>, super::Error> {
        let _timing = super::WriterTiming::new("");
        Ok(self.db.with_conn(|connection| {
            let mut query = connection.prepare_cached(
                "SELECT part FROM harness_runner_closed_part
                 WHERE collect_at IS NOT NULL AND collect_at<=?1 AND damaged IS NULL
                 ORDER BY collect_at",
            )?;
            let parts = query
                .query_map(params![sql_i64(now)?], |row| row.get::<_, String>(0))?
                .collect();
            parts
        })?)
    }

    /// Part `name` has files to delete at `next`, or none when that is `None`.
    pub(crate) fn collect_part_at(
        &self,
        name: &str,
        next: Option<u64>,
    ) -> Result<(), super::Error> {
        let _timing = super::WriterTiming::new("");
        Ok(self
            .db
            .with_conn(|connection| {
                connection.execute(
                    "UPDATE harness_runner_closed_part SET collect_at=?2 WHERE part=?1",
                    params![name, next.map(sql_i64).transpose()?],
                )
            })
            .map(|_| ())?)
    }

    /// The agents' own chats that have a compaction provider: the ones whose closed messages
    /// are sealed. Workers and helper chats aren't. Read once, at the module's start.
    pub(crate) fn sealing_sessions(&self) -> Result<Vec<String>, super::Error> {
        let _timing = super::WriterTiming::new("");
        Ok(self.db.with_conn(|connection| {
            let mut query = connection.prepare(
                "SELECT session_ref FROM harness_runner_session
                 WHERE json_extract(record,'$.expired_at') IS NULL
                   AND json_extract(record,'$.launch.agent') IS NOT NULL
                   AND json_extract(record,'$.compaction') IS NOT NULL
                 ORDER BY json_extract(record,'$.last_activity') DESC, session_ref",
            )?;
            let sessions = query
                .query_map([], |row| row.get::<_, String>(0))?
                .collect();
            sessions
        })?)
    }
}
