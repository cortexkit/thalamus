//! What stood beside a message before a change of harness brought it into this session.
//!
//! A change of harness writes the messages in use into the new harness's own files. Those have
//! no place for what the runner knows about a message: when it was written, which run it belongs
//! to, who sent it, the keys and times of its calls. The runner keeps that here, with the names
//! of the parts already those of this session's messages, and every read of such a message
//! answers from here instead of from the file.
//!
//! The rows arrive with the staged session and are inserted when it starts, before its messages
//! are indexed. An undo of a message removes its row; the same write puts it back when it stores
//! the message again, as a rewrite of the history's end does.

use super::{params, Tx};
use crate::sqlite_integer::{read_u64, sql_i64};
use cortexkit_role_llm_runner::harness_move::EntryFacts;
use cortexkit_role_llm_runner::read::DisplayReasoning;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

/// One message's row.
#[derive(Clone, Debug, PartialEq)]
pub struct MovedMessage {
    pub mid: String,
    /// When the message was written, as the session it came from had it in its index.
    pub written_at: u64,
    /// `None` for a message that the move itself wrote, such as the result of a call that was
    /// interrupted. It reads as any message of this harness does.
    pub beside: Option<Beside>,
}

/// What is served beside a message. A member added later is absent in the rows stored before it.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct Beside {
    pub facts: EntryFacts,
    /// Kept outside the closed EntryFacts object so a rollback can still read this row.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::runner::turn_end_stamp::decode_optional"
    )]
    pub(crate) turn_end_word: Option<crate::runner::turn_end_stamp::TurnEndStamp>,
    /// The modules that changed the message before it was first stored. It stands here and not
    /// in `facts`, which decode only as a whole: a build from before it would refuse the row.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changed_by: Vec<String>,
    /// The calls that never ran because their arguments arrived incomplete. The contract's facts
    /// have no member for this reason, which a read gives beside the call's times.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub incomplete_calls: Vec<String>,
    /// When the results of the message's calls were written, where they were a message of their
    /// own on the harness it came from and are stored with their calls here. A later change to
    /// a harness that stores them apart writes that message again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub results_at: Option<u64>,
    /// The words of the message's reasoning that this harness's own message doesn't hold, because
    /// they had no signature usable here ([`crate::runner::thinking`]). They are for the apps and
    /// for a later change of harness, never for a model.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub left_out: Vec<DisplayReasoning>,
}

const COLUMNS: &str = "mid,written_at,beside";

fn message(row: &rusqlite::Row<'_>) -> rusqlite::Result<MovedMessage> {
    Ok(MovedMessage {
        mid: row.get(0)?,
        written_at: read_u64(row, 1)?,
        beside: row
            .get::<_, Option<String>>(2)?
            .map(|text| super::decode(&text))
            .transpose()?,
    })
}

fn listed(mids: &[&str]) -> rusqlite::Result<String> {
    serde_json::to_string(mids)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

impl MovedMessage {
    /// Keep this row for session `session_ref`.
    pub(crate) fn insert(
        &self,
        conn: &rusqlite::Connection,
        session_ref: &str,
    ) -> rusqlite::Result<()> {
        let beside = self.beside.as_ref();
        conn.prepare_cached(
            "INSERT INTO harness_runner_moved_message
             (session_ref,mid,written_at,sender,send_id,client_message_id,beside)
             VALUES(?1,?2,?3,?4,?5,?6,?7)",
        )?
        .execute(params![
            session_ref,
            self.mid,
            sql_i64(self.written_at)?,
            // Columns of their own, so that a send that a caller repeats finds its message.
            beside.and_then(|beside| beside.facts.sender.as_ref()),
            beside.and_then(|beside| beside.facts.send_id.as_ref()),
            beside.and_then(|beside| beside.facts.client_message_id.as_ref()),
            beside
                .map(serde_json::to_string)
                .transpose()
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?,
        ])?;
        Ok(())
    }
}

impl Tx<'_> {
    /// What a switch kept beside one message, by its primary key.
    pub(crate) fn moved_beside(&self, mid: &str) -> rusqlite::Result<Option<Beside>> {
        use rusqlite::OptionalExtension as _;
        self.tx
            .prepare_cached(
                "SELECT beside FROM harness_runner_moved_message WHERE session_ref=?1 AND mid=?2",
            )?
            .query_row(params![self.session_ref, mid], |row| {
                row.get::<_, Option<String>>(0)
            })
            .optional()?
            .flatten()
            .map(|text| super::decode(&text))
            .transpose()
    }

    /// Whether a change of harness brought any message into this session. Every other session
    /// pays this one lookup and nothing more.
    fn has_moved_messages(&self) -> rusqlite::Result<bool> {
        self.tx
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_moved_message WHERE session_ref=?1)",
            )?
            .query_row([self.session_ref], |row| row.get(0))
    }

    /// The rows of those of `mids` that came from another harness, by message id.
    pub(crate) fn moved_messages(
        &self,
        mids: &[&str],
    ) -> rusqlite::Result<HashMap<String, MovedMessage>> {
        if mids.is_empty() || !self.has_moved_messages()? {
            return Ok(HashMap::new());
        }
        self.tx
            .prepare_cached(&format!(
                "SELECT {COLUMNS} FROM harness_runner_moved_message
                 WHERE session_ref=?1 AND mid IN (SELECT value FROM json_each(?2))"
            ))?
            .query_map(params![self.session_ref, listed(mids)?], |row| {
                let message = message(row)?;
                Ok((message.mid.clone(), message))
            })?
            .collect()
    }

    /// [`Self::moved_messages`] for the messages at `ordinals` of `lineage`, read at once.
    pub(crate) fn moved_messages_at(
        &self,
        lineage: &str,
        ordinals: &[u64],
    ) -> rusqlite::Result<HashMap<String, MovedMessage>> {
        let (Some(first), Some(last)) = (ordinals.iter().min(), ordinals.iter().max()) else {
            return Ok(HashMap::new());
        };
        if !self.has_moved_messages()? {
            return Ok(HashMap::new());
        }
        self.tx
            .prepare_cached(
                "SELECT m.mid,m.written_at,m.beside FROM harness_runner_entry e
                 CROSS JOIN harness_runner_moved_message m
                   ON m.session_ref=e.session_ref AND m.mid=e.mid
                 WHERE e.session_ref=?1 AND e.lineage=?2 AND e.ordinal BETWEEN ?3 AND ?4",
            )?
            .query_map(
                params![self.session_ref, lineage, sql_i64(*first)?, sql_i64(*last)?],
                |row| {
                    let message = message(row)?;
                    Ok((message.mid.clone(), message))
                },
            )?
            .collect()
    }

    /// When those of `mids` that came from another harness were written.
    pub(crate) fn moved_times(&self, mids: &[&str]) -> rusqlite::Result<HashMap<String, u64>> {
        if mids.is_empty() || !self.has_moved_messages()? {
            return Ok(HashMap::new());
        }
        self.tx
            .prepare_cached(
                "SELECT mid,written_at FROM harness_runner_moved_message
                 WHERE session_ref=?1 AND mid IN (SELECT value FROM json_each(?2))",
            )?
            .query_map(params![self.session_ref, listed(mids)?], |row| {
                Ok((row.get(0)?, read_u64(row, 1)?))
            })?
            .collect()
    }

    /// Forget the rows of `mids`, which leave the session. A later part of this write can store
    /// some of them again ([`Self::return_moved_messages`]).
    pub(super) fn cut_moved_messages(&self, mids: &[&str]) -> rusqlite::Result<()> {
        let cut = self.moved_messages(mids)?;
        if cut.is_empty() {
            return Ok(());
        }
        self.tx.execute(
            "DELETE FROM harness_runner_moved_message
             WHERE session_ref=?1 AND mid IN (SELECT value FROM json_each(?2))",
            params![self.session_ref, listed(mids)?],
        )?;
        self.cut_moved.borrow_mut().extend(cut);
        Ok(())
    }

    /// Put back the rows that this write removed with messages it now stores again.
    pub(super) fn return_moved_messages(&self, mids: &[&str]) -> rusqlite::Result<()> {
        let mut cut = self.cut_moved.borrow_mut();
        if cut.is_empty() {
            return Ok(());
        }
        for mid in mids {
            if let Some(message) = cut.remove(*mid) {
                message.insert(self.tx, self.session_ref)?;
            }
        }
        Ok(())
    }
}

/// The rows a write removed, until it ends.
pub(super) type CutMoved = std::cell::RefCell<BTreeMap<String, MovedMessage>>;

#[cfg(test)]
mod tests;
