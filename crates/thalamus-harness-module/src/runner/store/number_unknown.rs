//! The stretches of a session's old history whose part numbers the runner can't place.
//!
//! The compaction contract numbers a session's parts per stretch between two stored
//! checkpoints (its T9). The runner stores no checkpoints of its own below a session's
//! window, so its stretches are bounded only by the session's start, a move's checkpoint
//! and the window's base: one stretch per session, two for a session moved here from
//! another host (its moved history, numbered by position from the start up to the move's
//! cut, and the history from there up to the window). A stretch keeps its numbers only
//! when counting its numbered parts up from the checkpoint below lands exactly on the one
//! above; otherwise, and also when one of its messages can't be read or counted, the whole
//! stretch has unknown numbers. Its entries are then served with their numbered parts
//! carrying no number and the entry marked `numbers_unknown`, and a read naming one of its
//! numbers is refused.
//!
//! A stretch is stored here the first time it is found unknown, before any read serves an
//! entry of it, and it never changes after that (the contract's T10): every later read
//! serves its entries the same way. It is kept by the ids of its first and last message
//! rather than by history line, so a rewrite that leaves those messages where they were
//! (an undo of newer messages, say) keeps it; a rewrite that moves either of them makes it
//! stop holding, and the fill then decides that history again.

use super::*;
use crate::sqlite_integer::{read_u64, sql_i64};

/// The migration chain creating the stretches' table, a namespace of its own: a build
/// that doesn't know the namespace ignores it, and older builds serve no read from the
/// numbers table, so rolling back leaves the table unread and harmless.
pub(crate) const NAMESPACE: &str = "runner_number_unknown";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_runner_number_unknown (
    session_ref TEXT NOT NULL,
    kind TEXT NOT NULL,
    first INTEGER NOT NULL,
    last INTEGER NOT NULL,
    first_mid TEXT NOT NULL,
    last_mid TEXT NOT NULL,
    low INTEGER NOT NULL,
    high INTEGER NOT NULL,
    through_mid TEXT,
    cause TEXT NOT NULL,
    PRIMARY KEY (session_ref, kind)
) WITHOUT ROWID;",
}];

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner number unknown schema ahead".into());
    }
    Ok(())
}

/// Which of a session's stretches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// The history below the window's base, down to the session's start or, on a moved
    /// session, to the message after the move's cut.
    Down,
    /// A moved session's moved history, from its first message up to the move's cut.
    Moved,
}

impl Kind {
    fn label(self) -> &'static str {
        match self {
            Kind::Down => "down",
            Kind::Moved => "moved",
        }
    }
}

/// Why a stretch's numbers are unknown.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cause {
    /// Counting the stretch's numbered parts doesn't land on the checkpoint that bounds it.
    CountMissed,
    /// One of its messages couldn't be read as it was taken in, so it can't be counted.
    Unreadable,
}

impl Cause {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Cause::CountMissed => "count_missed",
            Cause::Unreadable => "unreadable",
        }
    }
}

/// One stretch with unknown numbers, as stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Stretch {
    pub kind: Kind,
    /// Its first and last index ordinal, inclusive, and the ids of the messages there.
    pub first: u64,
    pub last: u64,
    pub first_mid: String,
    pub last_mid: String,
    /// The checkpoint below it and the one above: its parts were shown numbers in
    /// `low + 1 ..= high`, and a read naming one of those can't be answered.
    pub low: u64,
    pub high: u64,
    /// The newest of its messages that holds a part of a numbered kind, when one does: a
    /// view must cut through it or later (the contract's T11).
    pub through_mid: Option<String>,
    pub cause: String,
}

impl Stretch {
    /// Whether index ordinal `ordinal` lies in the stretch.
    pub(crate) fn holds(&self, ordinal: u64) -> bool {
        (self.first..=self.last).contains(&ordinal)
    }

    /// Whether part number `tag` is one the stretch's parts were given.
    pub(crate) fn covers(&self, tag: u64) -> bool {
        tag > self.low && tag <= self.high
    }
}

/// The numbers among `tags` that one of `stretches` covers, in the order named.
pub(crate) fn covered(stretches: &[Stretch], tags: &[u64]) -> Vec<u64> {
    tags.iter()
        .copied()
        .filter(|&tag| stretches.iter().any(|stretch| stretch.covers(tag)))
        .collect()
}

/// The message a view must cut through or past when the session has stretches with
/// unknown numbers: the newest message holding a numbered part among them.
pub(crate) fn unknown_through(stretches: &[Stretch]) -> Option<String> {
    stretches
        .iter()
        .filter(|stretch| stretch.through_mid.is_some())
        .max_by_key(|stretch| stretch.last)
        .and_then(|stretch| stretch.through_mid.clone())
}

impl Tx<'_> {
    /// The session's stretches with unknown numbers that still hold on line `lineage`:
    /// the line still holds their first and last message where they were found.
    pub(crate) fn numbers_unknown(&self, lineage: &str) -> rusqlite::Result<Vec<Stretch>> {
        let mut query = self.tx.prepare_cached(
            "SELECT kind, first, last, first_mid, last_mid, low, high, through_mid, cause
             FROM harness_runner_number_unknown WHERE session_ref=?1 ORDER BY first",
        )?;
        let stored = query
            .query_map([self.session_ref], |r| {
                let kind: String = r.get(0)?;
                Ok(Stretch {
                    kind: if kind == "moved" {
                        Kind::Moved
                    } else {
                        Kind::Down
                    },
                    first: read_u64(r, 1)?,
                    last: read_u64(r, 2)?,
                    first_mid: r.get(3)?,
                    last_mid: r.get(4)?,
                    low: read_u64(r, 5)?,
                    high: read_u64(r, 6)?,
                    through_mid: r.get(7)?,
                    cause: r.get(8)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut holding = Vec::with_capacity(stored.len());
        for stretch in stored {
            if self.entry_mid(lineage, stretch.first)?.as_deref() == Some(&stretch.first_mid)
                && self.entry_mid(lineage, stretch.last)?.as_deref() == Some(&stretch.last_mid)
            {
                holding.push(stretch);
            }
        }
        Ok(holding)
    }

    /// Fix the session's stretch of `kind` on line `lineage`, ordinals `first..=last`, as
    /// having unknown numbers, unless a stretch of that kind already holds there, which
    /// then stays as it is. `low` and `high` are the checkpoints bounding it, and
    /// `through_mid` the newest of its messages holding a numbered part. The rows of the
    /// numbers table inside it are deleted: none of them is ever served. Answers the
    /// stretch that holds afterwards.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn fix_numbers_unknown(
        &self,
        lineage: &str,
        kind: Kind,
        first: u64,
        last: u64,
        low: u64,
        high: u64,
        through_mid: Option<&str>,
        cause: Cause,
    ) -> rusqlite::Result<Option<Stretch>> {
        if let Some(held) = self
            .numbers_unknown(lineage)?
            .into_iter()
            .find(|stretch| stretch.kind == kind)
        {
            return Ok(Some(held));
        }
        let (Some(first_mid), Some(last_mid)) = (
            self.entry_mid(lineage, first)?,
            self.entry_mid(lineage, last)?,
        ) else {
            return Ok(None);
        };
        self.tx.execute(
            "INSERT OR REPLACE INTO harness_runner_number_unknown
             (session_ref, kind, first, last, first_mid, last_mid, low, high, through_mid, cause)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            params![
                self.session_ref,
                kind.label(),
                sql_i64(first)?,
                sql_i64(last)?,
                first_mid,
                last_mid,
                sql_i64(low)?,
                sql_i64(high)?,
                through_mid,
                cause.label()
            ],
        )?;
        self.tx.execute(
            "DELETE FROM harness_runner_message_numbers WHERE session_ref=?1 AND ordinal>=?2 AND ordinal<=?3",
            params![self.session_ref, sql_i64(first)?, sql_i64(last)?],
        )?;
        Ok(self
            .numbers_unknown(lineage)?
            .into_iter()
            .find(|stretch| stretch.kind == kind))
    }
}
