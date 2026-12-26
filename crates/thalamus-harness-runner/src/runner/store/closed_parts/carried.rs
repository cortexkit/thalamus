//! A chat's sealed parts when the chat moves to another computer: which ones it can't do without,
//! what travels with its live session, and the records of what arrives.

use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use thalamus_harness_archive::{SealedPart, HARNESSES, REPLACED_KEPT_MS};

use super::{text, ClosedPart};
use crate::runner::store::Tx;
use crate::sqlite_integer::sql_i64;

/// What a chat's live session knows of the messages before it, as it travels with the session.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SealedHistory {
    /// The first message that this session wrote.
    pub first: u64,
    pub undo_floor: u64,
    pub earlier: Vec<SealedPart>,
    pub given: Vec<SealedPart>,
    /// The part that this session goes on writing.
    pub own: OwnPart,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OwnPart {
    pub part: String,
    pub first: u64,
    pub tag_before: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference: Option<SealedPart>,
}

impl SealedHistory {
    /// The part this session writes, when the chat can't do without it: it holds messages from
    /// before the last change of harness.
    pub(crate) fn needed_own(&self) -> Option<&SealedPart> {
        let own = self.own.reference.as_ref();
        own.filter(|_| self.own.first <= self.undo_floor)
    }
}

/// The parts that hold the messages a chat has nowhere else.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Behind {
    /// The chat has all its messages in its harness.
    Nothing,
    Parts(Vec<SealedPart>),
    /// The chat needs parts, and its records don't name them all.
    Unknown,
}

impl Tx<'_> {
    /// The parts without which the chat of this session isn't whole.
    pub(crate) fn parts_behind(&self) -> rusqlite::Result<Behind> {
        let closed = self.closed_session()?;
        let given = closed.as_ref().and_then(|closed| closed.given.last());
        let given = given.map_or(0, |part| part.through.ordinal);
        // The harness has the messages from the session's own first one on.
        let first = closed.as_ref().map_or(1, |closed| closed.first);
        let border = self.border()?.map_or(0, |border| border.ordinal);
        let border = border.max(given).max(first.saturating_sub(1));
        if border == 0 {
            return Ok(Behind::Nothing);
        }
        let Some(closed) = closed else {
            return Ok(Behind::Unknown);
        };
        let mut parts = closed.earlier;
        if parts.last().map_or(0, |part| part.through.ordinal) < border {
            parts.extend(closed.part.reference);
        }
        let reached = parts.last().map_or(0, |part| part.through.ordinal);
        let whole = cortexkit_role_llm_runner::sealed::check_parts(&parts).is_ok();
        Ok(match whole && reached >= border {
            true => Behind::Parts(parts),
            false => Behind::Unknown,
        })
    }

    /// What this session takes along to another computer: only for a chat that needs parts, or
    /// whose own part, one of `locators`, moves with it. Another computer takes the chat in
    /// without it as one that never changed its harness.
    pub(crate) fn sealed_history(
        &self,
        locators: &[&str],
    ) -> rusqlite::Result<Option<SealedHistory>> {
        let Some(closed) = self.closed_session()? else {
            return Ok(None);
        };
        let own = closed.part.reference.as_ref();
        let moves = own.is_some_and(|own| locators.contains(&own.locator.as_str()));
        if !moves && self.parts_behind()? == Behind::Nothing {
            return Ok(None);
        }
        Ok(Some(SealedHistory {
            first: closed.first,
            undo_floor: closed.undo_floor,
            earlier: closed.earlier,
            given: closed.given,
            own: OwnPart {
                part: closed.part.part,
                first: closed.part.first,
                tag_before: closed.part.tag_before,
                reference: closed.part.reference,
            },
        }))
    }

    /// Give this session, which came from another computer, its place in the chat's parts.
    /// `carried` says that the part it goes on writing came too. That one is only left behind
    /// when the harness has all its messages. The session then begins a new part, or goes on
    /// with the one that it wrote here before it left.
    pub(crate) fn take_sealed_history(
        &self,
        history: &SealedHistory,
        carried: bool,
        now: u64,
    ) -> rusqlite::Result<()> {
        let own = &history.own;
        let name = if carried {
            own.part.clone()
        } else {
            let here = self.closed_session()?.map(|closed| closed.part);
            let again = here.filter(|here| {
                (here.first, here.tag_before) == (own.first, own.tag_before)
                    && here.damaged.is_none()
            });
            match again {
                Some(here) => here.part,
                None => {
                    let name = format!("part_{}", uuid::Uuid::new_v4().simple());
                    self.tx.execute(
                        "INSERT INTO harness_runner_closed_part(part,first,tag_before,changed_at)
                         VALUES(?1,?2,?3,?4)",
                        params![
                            name,
                            sql_i64(own.first)?,
                            sql_i64(own.tag_before)?,
                            sql_i64(now)?
                        ],
                    )?;
                    name
                }
            }
        };
        self.tx.execute(
            "DELETE FROM harness_runner_closed_session WHERE session_ref=?1",
            [self.session_ref],
        )?;
        self.join_closed_part(
            &name,
            history.first,
            history.undo_floor,
            &history.earlier,
            &history.given,
        )
    }

    /// The files of `part` are in place. `name` is the sealed session's.
    pub(crate) fn put_arrived_part(
        &self,
        name: &str,
        part: &SealedPart,
        now: u64,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT INTO harness_runner_closed_part
                 (part,first,tag_before,reference,changed_at,collect_at)
             VALUES(?1,?2,?3,?4,?5,?6)
             ON CONFLICT(part) DO UPDATE SET first=excluded.first,tag_before=excluded.tag_before,
                 reference=excluded.reference,damaged=NULL,changed_at=excluded.changed_at,
                 collect_at=excluded.collect_at",
            params![
                name,
                sql_i64(part.first)?,
                sql_i64(part.tag_before)?,
                text(part)?,
                sql_i64(now)?,
                sql_i64(now.saturating_add(REPLACED_KEPT_MS))?
            ],
        )?;
        Ok(())
    }

    /// Whether a chat of this computer names this module's part at `locator` as one before its
    /// own. A session that its chat has left doesn't count, and neither does the closed copy of
    /// one that moved to another computer: nothing reads the part through them any more.
    pub(crate) fn closed_part_is_earlier(&self, locator: &str) -> rusqlite::Result<bool> {
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_closed_session s, json_each(s.earlier) e
             WHERE s.earlier<>'[]' AND json_extract(e.value,'$.store')=?1
               AND json_extract(e.value,'$.locator')=?2
               AND NOT EXISTS(SELECT 1 FROM harness_runner_sealed_move m
                   WHERE m.source=s.session_ref AND m.left_at IS NOT NULL)
               AND NOT EXISTS(SELECT 1 FROM runner_move_freeze f
                   JOIN runner_move_cut c ON c.cut_id=f.cut_id
                   WHERE f.session_ref=s.session_ref AND c.step='released'))",
            params![HARNESSES, locator],
            |row| row.get(0),
        )
    }

    /// The session that goes on writing part `name`: the chat neither left it nor moved away.
    pub(crate) fn closed_part_writer(&self, name: &str) -> rusqlite::Result<Option<String>> {
        self.tx
            .query_row(
                "SELECT s.session_ref FROM harness_runner_closed_session s
                 WHERE s.part=?1 AND s.last IS NULL
                   AND NOT EXISTS(SELECT 1 FROM runner_move_freeze f
                       JOIN runner_move_cut c ON c.cut_id=f.cut_id
                       WHERE f.session_ref=s.session_ref AND c.step='released')
                 ORDER BY s.first DESC LIMIT 1",
                [name],
                |row| row.get(0),
            )
            .optional()
    }

    /// What this computer recorded of the part whose sealed session is `name`.
    pub(crate) fn closed_part_named(&self, name: &str) -> rusqlite::Result<Option<ClosedPart>> {
        self.tx
            .query_row(
                &format!(
                    "SELECT {} FROM harness_runner_closed_part p WHERE p.part=?1",
                    super::PART
                ),
                [name],
                super::part,
            )
            .optional()
    }
}
