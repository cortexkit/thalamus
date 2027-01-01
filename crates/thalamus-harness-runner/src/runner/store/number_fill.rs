//! Where the background fill of each session's old part numbers got to
//! (`runner::compaction::fill`), and the steps that fill reads and writes.
//!
//! The runner's numbers table (`message_numbers`) holds rows for the messages it took in
//! once the table existed, and for a session's window, written from the numbers the
//! window is mapped with. The messages below a session's cut that were taken in earlier
//! have none. The fill gives them theirs, a batch at a time: it counts each message's
//! numbered parts from its own body and numbers it so that its highest number is one
//! below the lowest number of the numbered message after it. It walks down from the
//! oldest row of the run of rows that reaches the window to the session's first message,
//! or, on a session moved here from another host, to the message after the move's cut.
//! There it checks the count: the first numbered part must take number 1 (after a move's
//! cut, one above the checkpoint the move's provider gave). A moved session's own moved
//! history, up to and including the move's cut, is numbered by position from 1, so the
//! fill writes it upwards from its first message, as the intake would have.
//!
//! The state kept here is one row per session: the history line it was taken on, how far
//! down the walk got (its frontier), the oldest row the walk started from (so a count
//! that fails the check can delete exactly the rows the walk wrote), whether the check
//! passed, how far up the moved history is numbered, and the outcome. A restart resumes
//! from it; a session moved to another history line starts again.

use super::message_numbers::Numbers;
use super::number_unknown::{Cause, Kind};
use super::*;
use crate::sqlite_integer::{optional_sql_i64, read_optional_u64, read_u64, sql_i64};

/// How many messages one step of the fill reads.
pub(crate) const BATCH: u64 = 64;

/// How many of a moved history's existing rows one step looks over before it answers,
/// so the write that looks stays short.
const SCAN: u64 = 2_048;

/// A session's fill, as stored.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FillState {
    /// The history line the state was taken on.
    pub lineage: String,
    /// Every message of the line has its row and the count was checked.
    pub filled: bool,
    /// The count failed its check: the number the session's first numbered part would
    /// take, and the one it must take.
    pub unfillable: Option<(i64, u64)>,
    /// The oldest row of the run the walk down started from: the rows below it are the
    /// walk's own.
    pub start: Option<u64>,
    /// The lowest ordinal whose row the walk down holds (its rows run from here up to the
    /// window without a gap).
    pub frontier: Option<u64>,
    /// The first numbered part at the walk's end was checked.
    pub checked: bool,
    /// On a moved session: the ordinal through which its moved history is numbered by
    /// position, and the highest number given through it.
    pub forward: Option<(u64, u64)>,
}

/// What the fill does next for a session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Next {
    /// Nothing for now: the session has no rows to count down from, or none of the rows
    /// above the gap numbers a part.
    Idle,
    /// Look again at once: a step looked over existing rows and read nothing.
    Again,
    /// Read the messages at ordinals `from..=through` and number them down from the
    /// numbered row `anchor` (its ordinal and lowest number) above them. The walk ends at
    /// `bottom`, where the first numbered part must take `expected`.
    Down {
        from: u64,
        through: u64,
        anchor: (u64, u64),
        bottom: u64,
        expected: u64,
    },
    /// Read the messages at ordinals `from..=through` of a moved history and number them
    /// up from `after`, the highest number given before them.
    Up {
        from: u64,
        through: u64,
        after: u64,
    },
    Filled,
    Unfillable {
        found: i64,
        expected: u64,
    },
}

/// One message the fill counted: its ordinal, id, and numbers.
pub(crate) type Counted = (u64, String, Numbers);

#[cfg(test)]
mod import_tests;

impl Tx<'_> {
    /// The session's fill state, as stored.
    pub fn number_fill_state(&self) -> rusqlite::Result<Option<FillState>> {
        self.tx
            .query_row(
                "SELECT lineage, state, start, frontier, checked, forward, forward_high, found, expected
                 FROM harness_runner_number_fill WHERE session_ref=?1",
                [self.session_ref],
                |r| {
                    let state: String = r.get(1)?;
                    let forward: Option<u64> = read_optional_u64(r, 5)?;
                    let forward_high: Option<u64> = read_optional_u64(r, 6)?;
                    let found: Option<i64> = r.get(7)?;
                    let expected: Option<u64> = read_optional_u64(r, 8)?;
                    Ok(FillState {
                        lineage: r.get(0)?,
                        filled: state == "filled",
                        unfillable: (state == "unfillable")
                            .then(|| found.zip(expected))
                            .flatten(),
                        start: read_optional_u64(r, 2)?,
                        frontier: read_optional_u64(r, 3)?,
                        checked: r.get(4)?,
                        forward: forward.zip(forward_high),
                    })
                },
            )
            .optional()
    }

    fn put_number_fill_state(&self, state: &FillState) -> rusqlite::Result<()> {
        let label = match (state.unfillable, state.filled) {
            (Some(_), _) => "unfillable",
            (None, true) => "filled",
            (None, false) => "filling",
        };
        self.tx.execute(
            "INSERT OR REPLACE INTO harness_runner_number_fill
             (session_ref, lineage, state, start, frontier, checked, forward, forward_high, found, expected)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            params![
                self.session_ref,
                state.lineage,
                label,
                optional_sql_i64(state.start)?,
                optional_sql_i64(state.frontier)?,
                state.checked,
                optional_sql_i64(state.forward.map(|(at, _)| at))?,
                optional_sql_i64(state.forward.map(|(_, high)| high))?,
                state.unfillable.map(|(found, _)| found),
                optional_sql_i64(state.unfillable.map(|(_, expected)| expected))?
            ],
        )?;
        Ok(())
    }

    /// The row at `ordinal`: its message and numbers.
    pub(crate) fn message_number_row(
        &self,
        ordinal: u64,
    ) -> rusqlite::Result<Option<(String, Numbers)>> {
        self.tx
            .query_row(
                "SELECT mid, low, high FROM harness_runner_message_numbers WHERE session_ref=?1 AND ordinal=?2",
                params![self.session_ref, sql_i64(ordinal)?],
                |r| {
                    let (low, high): (Option<u64>, Option<u64>) = (read_optional_u64(r, 1)?, read_optional_u64(r, 2)?);
                    Ok((r.get(0)?, low.zip(high)))
                },
            )
            .optional()
    }

    /// Whether the row at `ordinal` names the message line `lineage` holds there.
    fn row_names_entry(&self, lineage: &str, ordinal: u64) -> rusqlite::Result<bool> {
        let row = self.message_number_row(ordinal)?;
        Ok(match row {
            Some((mid, _)) => self.entry_mid(lineage, ordinal)?.as_deref() == Some(mid.as_str()),
            None => false,
        })
    }

    /// The oldest row of the newest run of rows with no ordinal missing between them:
    /// the run that reaches the window. `None` when the session has no row.
    fn numbers_run_start(&self) -> rusqlite::Result<Option<u64>> {
        self.tx.query_row(
            "SELECT MAX(r.ordinal) FROM harness_runner_message_numbers r
             WHERE r.session_ref=?1 AND NOT EXISTS(SELECT 1 FROM harness_runner_message_numbers p
                 WHERE p.session_ref=?1 AND p.ordinal=r.ordinal-1)",
            [self.session_ref],
            |r| read_optional_u64(r, 0),
        )
    }

    /// The oldest row at or above `ordinal` that numbers a part: its ordinal and lowest
    /// number.
    pub(in crate::runner) fn lowest_numbered_from(
        &self,
        ordinal: u64,
    ) -> rusqlite::Result<Option<(u64, u64)>> {
        self.tx
            .query_row(
                "SELECT ordinal, low FROM harness_runner_message_numbers
                 WHERE session_ref=?1 AND ordinal>=?2 AND low IS NOT NULL ORDER BY ordinal LIMIT 1",
                params![self.session_ref, sql_i64(ordinal)?],
                |r| Ok((read_u64(r, 0)?, read_u64(r, 1)?)),
            )
            .optional()
    }

    /// The first of the newest rows up to `ordinal` that hold a number above `checkpoint`.
    /// Reads only those and the one before them.
    pub(in crate::runner) fn numbered_above(
        &self,
        ordinal: u64,
        checkpoint: u64,
    ) -> rusqlite::Result<Option<u64>> {
        let mut query = self.tx.prepare_cached(
            "SELECT ordinal, high FROM harness_runner_message_numbers
             WHERE session_ref=?1 AND ordinal<=?2 AND low IS NOT NULL ORDER BY ordinal DESC",
        )?;
        let mut rows = query.query(params![self.session_ref, sql_i64(ordinal)?])?;
        let mut first = None;
        while let Some(row) = rows.next()? {
            if read_u64(row, 1)? <= checkpoint {
                break;
            }
            first = Some(read_u64(row, 0)?);
        }
        Ok(first)
    }

    /// The ordinal of the first message line `lineage` holds.
    fn first_entry_ordinal(&self, lineage: &str) -> rusqlite::Result<Option<u64>> {
        self.tx.query_row(
            "SELECT MIN(ordinal) FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2",
            params![self.session_ref, lineage],
            |r| read_optional_u64(r, 0),
        )
    }

    /// The session's fill state on line `lineage`: the stored one, or a fresh one when
    /// none is stored or it was taken on another line.
    fn number_fill_on(&self, lineage: &str) -> rusqlite::Result<FillState> {
        Ok(match self.number_fill_state()? {
            Some(state) if state.lineage == lineage => state,
            _ => FillState {
                lineage: lineage.to_owned(),
                ..FillState::default()
            },
        })
    }

    /// What the fill does next for the session, on its current line `lineage`. `moved`
    /// is the cut and checkpoint of the session's move here from another host, when it
    /// moved. Records what it learns on the way (where the walk stands, a passed check,
    /// how far up a moved history is numbered, the outcome).
    ///
    /// A count that misses its check doesn't end the fill: the history it walked becomes
    /// a stretch with unknown numbers ([`super::number_unknown`]), fixed before any read
    /// serves an entry of it, and a moved session's moved history, a stretch of its own,
    /// is still numbered.
    pub(crate) fn number_fill_next(
        &self,
        lineage: &str,
        moved: Option<(&str, u64)>,
    ) -> rusqlite::Result<Next> {
        self.number_fill_next_from(lineage, moved, 0)
    }

    pub(crate) fn number_fill_next_from(
        &self,
        lineage: &str,
        moved: Option<(&str, u64)>,
        tag_floor: u64,
    ) -> rusqlite::Result<Next> {
        let mut state = self.number_fill_on(lineage)?;
        let Some(first) = self.first_entry_ordinal(lineage)? else {
            return Ok(Next::Idle);
        };
        let cut = match moved {
            Some((through, _)) => self.entry_ordinal(lineage, through)?,
            None => None,
        };
        // Where the walk down ends, and the number the first numbered part there takes. A
        // moved session whose move's cut a revert removed numbers every message above the
        // checkpoint (`crate::neutral::number_session`).
        let (bottom, expected) = match (moved, cut) {
            (Some((_, checkpoint)), Some(cut)) => (cut + 1, checkpoint + 1),
            (Some((_, checkpoint)), None) => (first, checkpoint + 1),
            (None, _) => (first, tag_floor + 1),
        };
        let stretches = self.numbers_unknown(lineage)?;
        // A session an earlier build marked `unfillable` had the rows of its walk deleted
        // then, and has no stretch stored yet: its stretch is fixed now, before a read
        // serves any of it.
        if let Some((found, _)) = state.unfillable {
            if !stretches.iter().any(|stretch| stretch.kind == Kind::Down) {
                return self.numbers_unfillable(
                    state,
                    bottom,
                    found,
                    expected,
                    Cause::CountMissed,
                    None,
                );
            }
        }
        let down_unknown = stretches.iter().any(|stretch| stretch.kind == Kind::Down);
        let kept = match state.frontier {
            Some(frontier) if !down_unknown && self.row_names_entry(lineage, frontier)? => {
                Some(frontier)
            }
            _ => None,
        };
        if !down_unknown {
            let frontier = match kept {
                Some(frontier) => frontier,
                None => {
                    state.filled = false;
                    state.checked = false;
                    match self.numbers_run_start()? {
                        Some(start) => start,
                        None => return Ok(Next::Idle),
                    }
                }
            };
            state.frontier = Some(frontier);
            state.start = Some(state.start.map_or(frontier, |start| start.max(frontier)));
            if frontier > bottom {
                state.filled = false;
                let Some(anchor) = self.lowest_numbered_from(frontier)? else {
                    self.put_number_fill_state(&state)?;
                    return Ok(Next::Idle);
                };
                self.put_number_fill_state(&state)?;
                return Ok(Next::Down {
                    from: frontier.saturating_sub(BATCH).max(bottom),
                    through: frontier - 1,
                    anchor,
                    bottom,
                    expected,
                });
            }
            if !state.checked {
                if let Some((_, low)) = self.lowest_numbered_from(bottom)? {
                    // Only a walk that counted messages below its start can miss its check:
                    // their numbers then become a stretch with unknown numbers. When the
                    // window's numbered rows already reach `bottom`, nothing lies between
                    // to mark: the mismatch is in the window's own rows, the numbers its
                    // model requests have already shown, so those rows are kept as they
                    // are and the fill ends. (A chat moved from another harness
                    // can have the message kept after the move's cut numbered at the
                    // checkpoint itself.) Marking nothing and checking again would find
                    // the same mismatch at every step.
                    let walked = state.start.is_some_and(|start| start > bottom);
                    if low != expected && walked {
                        return self.numbers_unfillable(
                            state,
                            bottom,
                            low as i64,
                            expected,
                            Cause::CountMissed,
                            None,
                        );
                    }
                }
                state.checked = true;
            }
        }
        let moved_unknown = stretches.iter().any(|stretch| stretch.kind == Kind::Moved);
        if let Some(cut) = cut.filter(|_| !moved_unknown) {
            let (mut at, mut high) = state.forward.unwrap_or((first - 1, tag_floor));
            let mut looked = 0;
            while at < cut {
                if looked == SCAN {
                    state.forward = Some((at, high));
                    self.put_number_fill_state(&state)?;
                    return Ok(Next::Again);
                }
                looked += 1;
                let next = at + 1;
                let fits = match self.message_number_row(next)? {
                    Some((mid, numbers))
                        if self.entry_mid(lineage, next)?.as_deref() == Some(mid.as_str())
                            && numbers.is_none_or(|(low, _)| low == high + 1) =>
                    {
                        numbers
                    }
                    _ => {
                        state.forward = Some((at, high));
                        state.filled = false;
                        self.put_number_fill_state(&state)?;
                        return Ok(Next::Up {
                            from: next,
                            through: (next + BATCH - 1).min(cut),
                            after: high,
                        });
                    }
                };
                if let Some((_, row_high)) = fits {
                    high = row_high;
                }
                at = next;
            }
            state.forward = Some((at, high));
        }
        // Done: every message has its row or lies in a stretch with unknown numbers. Such
        // a session is `filled` too: the fill has nothing more to do for it, and its reads
        // take the stretch from its own table.
        let newly = !state.filled;
        state.filled = true;
        state.unfillable = None;
        if newly || kept.is_none() {
            self.put_number_fill_state(&state)?;
        }
        Ok(Next::Filled)
    }

    /// The walk down from the window found its count missing its check (the session's
    /// first numbered part would take `found`, not `expected`), or met a message it can't
    /// count (`cause`): the history it walks, from `bottom` up to the row it started from,
    /// becomes a stretch with unknown numbers, its rows deleted. `newest_numbered` is the
    /// newest message of a step not yet written that holds a numbered part, when the walk
    /// wrote no row of one below its start yet. The fill goes on with a moved session's
    /// moved history, if any.
    fn numbers_unfillable(
        &self,
        mut state: FillState,
        bottom: u64,
        found: i64,
        expected: u64,
        cause: Cause,
        newest_numbered: Option<&str>,
    ) -> rusqlite::Result<Next> {
        let lineage = state.lineage.clone();
        let start = match state.start {
            Some(start) => start,
            None => self.numbers_run_start()?.unwrap_or(bottom),
        };
        if start > bottom {
            // The numbers the stretch's parts were shown lie between the checkpoint below
            // it and the lowest number above it.
            let high = self
                .lowest_numbered_from(start)?
                .map_or(expected.saturating_sub(1), |(_, low)| low.saturating_sub(1));
            let walked: Option<String> = self
                .tx
                .query_row(
                    "SELECT mid FROM harness_runner_message_numbers
                     WHERE session_ref=?1 AND ordinal>=?2 AND ordinal<?3 AND low IS NOT NULL
                     ORDER BY ordinal DESC LIMIT 1",
                    params![self.session_ref, sql_i64(bottom)?, sql_i64(start)?],
                    |r| r.get(0),
                )
                .optional()?;
            // Without a counted message holding a numbered part, the stretch's newest
            // message stands for it: a view cutting through it or later cuts through every
            // message of the stretch.
            let last_mid = self.entry_mid(&lineage, start - 1)?;
            let through = walked
                .or_else(|| newest_numbered.map(str::to_owned))
                .or(last_mid);
            let fixed = self.fix_numbers_unknown(
                &lineage,
                Kind::Down,
                bottom,
                start - 1,
                expected.saturating_sub(1),
                high,
                through.as_deref(),
                cause,
            )?;
            // The line no longer holds the stretch's ends (it changed under the step): the
            // session is left marked as the count found it, and the fill stops rather than
            // walk the same history again at once. Its next run fixes the stretch.
            if fixed.is_none() {
                state.unfillable = Some((found, expected));
                state.filled = false;
                self.put_number_fill_state(&state)?;
                return Ok(Next::Idle);
            }
        }
        state.unfillable = None;
        state.filled = false;
        state.frontier = None;
        state.checked = false;
        self.put_number_fill_state(&state)?;
        Ok(Next::Unfillable { found, expected })
    }

    /// Whether the session's record still names line `lineage`, and the line still holds
    /// each of `counted` at its ordinal.
    fn fill_still_holds(&self, lineage: &str, counted: &[Counted]) -> rusqlite::Result<bool> {
        let current: Option<String> = self
            .tx
            .query_row(
                "SELECT json_extract(record,'$.lineage') FROM harness_runner_session WHERE session_ref=?1",
                [self.session_ref],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        if current.as_deref() != Some(lineage) {
            return Ok(false);
        }
        for (ordinal, mid, _) in counted {
            if self.entry_mid(lineage, *ordinal)?.as_deref() != Some(mid.as_str()) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn put_counted(&self, counted: &[Counted]) -> rusqlite::Result<Option<u64>> {
        let mut put = self.tx.prepare_cached(
            "INSERT OR REPLACE INTO harness_runner_message_numbers(session_ref,ordinal,mid,low,high) VALUES (?1,?2,?3,?4,?5)",
        )?;
        let mut high = None;
        for (ordinal, mid, numbers) in counted {
            let numbers = self.imported_message_numbers(mid)?.unwrap_or(*numbers);
            high = numbers.map(|(_, high)| high).or(high);
            put.execute(params![
                self.session_ref,
                sql_i64(*ordinal)?,
                mid,
                optional_sql_i64(numbers.map(|(low, _)| low))?,
                optional_sql_i64(numbers.map(|(_, high)| high))?
            ])?;
        }
        Ok(high)
    }

    /// Store the rows of a step down ([`Next::Down`]): `counted`, oldest first, numbered
    /// down from `anchor`, which must still be the numbered row the step counted from,
    /// with the row at `through + 1` still the walk's frontier. Answers `false`, writing
    /// nothing, when the session changed since the step was planned: it plans again.
    pub(crate) fn put_numbers_down(
        &self,
        lineage: &str,
        anchor: (u64, u64),
        counted: &[Counted],
    ) -> rusqlite::Result<bool> {
        let (Some(oldest), Some(newest)) = (counted.first(), counted.last()) else {
            return Ok(false);
        };
        let mut state = self.number_fill_on(lineage)?;
        let anchored = matches!(self.message_number_row(anchor.0)?,
            Some((_, Some((low, _)))) if low == anchor.1);
        if state.frontier != Some(newest.0 + 1)
            || !anchored
            || !self.row_names_entry(lineage, newest.0 + 1)?
            || !self.fill_still_holds(lineage, counted)?
        {
            return Ok(false);
        }
        self.put_counted(counted)?;
        state.frontier = Some(oldest.0);
        self.put_number_fill_state(&state)?;
        Ok(true)
    }

    /// Store the rows of a step up a moved history ([`Next::Up`]): `counted`, oldest
    /// first, numbered by position after the rows below them, which must still be where
    /// the step found the numbering standing. `false`, writing nothing, when the session
    /// changed since.
    pub(crate) fn put_numbers_up(
        &self,
        lineage: &str,
        after: u64,
        counted: &[Counted],
    ) -> rusqlite::Result<bool> {
        let (Some(oldest), Some(newest)) = (counted.first(), counted.last()) else {
            return Ok(false);
        };
        let mut state = self.number_fill_on(lineage)?;
        let standing = state
            .forward
            .is_some_and(|(at, high)| at + 1 == oldest.0 && high == after);
        if !standing || !self.fill_still_holds(lineage, counted)? {
            return Ok(false);
        }
        let high = self.put_counted(counted)?.unwrap_or(after);
        state.forward = Some((newest.0, high));
        self.put_number_fill_state(&state)?;
        Ok(true)
    }

    /// A step down found the session's first numbered part would take `found`, not
    /// `expected` ([`Next::Down`]'s check, met before the walk's end because the count
    /// ran past number 1), or met a message it can't count (`cause`). As
    /// [`Self::number_fill_next`] treats a failed check: the history the walk covers
    /// becomes a stretch with unknown numbers. `newest_numbered` is the newest message of
    /// the step holding a numbered part, if the step knows one.
    pub(crate) fn mark_numbers_unfillable(
        &self,
        lineage: &str,
        bottom: u64,
        found: i64,
        expected: u64,
        cause: Cause,
        newest_numbered: Option<&str>,
    ) -> rusqlite::Result<()> {
        let state = self.number_fill_on(lineage)?;
        self.numbers_unfillable(state, bottom, found, expected, cause, newest_numbered)?;
        Ok(())
    }

    /// A step up a moved session's moved history met a message it can't count: the moved
    /// history, from the line's first message up to the move's cut (`through`), becomes a
    /// stretch with unknown numbers, bounded by the session's start (above the numbers of
    /// its sealed messages, if it has any) and the checkpoint its provider gave at the move. The fill then has nothing more to number there.
    pub(crate) fn mark_moved_unknown(
        &self,
        lineage: &str,
        through: &str,
        checkpoint: u64,
    ) -> rusqlite::Result<()> {
        let (Some(first), Some(cut)) = (
            self.first_entry_ordinal(lineage)?,
            self.entry_ordinal(lineage, through)?,
        ) else {
            return Ok(());
        };
        self.fix_numbers_unknown(
            lineage,
            Kind::Moved,
            first,
            cut,
            self.border()?.map_or(0, |border| border.tag_checkpoint),
            checkpoint,
            Some(through),
            Cause::Unreadable,
        )?;
        let mut state = self.number_fill_on(lineage)?;
        state.forward = Some((cut, 0));
        self.put_number_fill_state(&state)?;
        Ok(())
    }

    /// A read found the row at `ordinal` doesn't fit its message: delete that row and
    /// every row below it, and start the session's fill again from the rows left. Answers
    /// how many rows went.
    pub fn refill_numbers_through(&self, ordinal: u64) -> rusqlite::Result<usize> {
        let deleted = self.tx.execute(
            "DELETE FROM harness_runner_message_numbers WHERE session_ref=?1 AND ordinal<=?2",
            params![self.session_ref, sql_i64(ordinal)?],
        )?;
        if let Some(mut state) = self.number_fill_state()? {
            state.filled = false;
            state.frontier = None;
            state.checked = false;
            state.forward = None;
            self.put_number_fill_state(&state)?;
        }
        Ok(deleted)
    }

    /// The index entries at ordinals `from..=through` of line `lineage`, oldest first,
    /// their bodies there only when the runner holds them: the caller reads the rest back
    /// from the harness after its transaction ([`Store::number_fill_entries_later`]).
    pub fn number_fill_entries(
        &self,
        lineage: &str,
        from: u64,
        through: u64,
    ) -> rusqlite::Result<Vec<super::entries::Entry>> {
        let mut query = self.tx.prepare_cached(&format!(
            "SELECT {} FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?3 AND ordinal<=?4 ORDER BY ordinal",
            super::entries::COLUMNS
        ))?;
        let found = query
            .query_map(
                params![self.session_ref, lineage, sql_i64(from)?, sql_i64(through)?],
                super::entries::extract,
            )?
            .collect();
        found
    }
}

impl Store {
    /// Read a fill step's contiguous range and its host predecessor in one snapshot,
    /// then release the connection before asking the host for bodies. Runner-written
    /// ordinals do not have host ids, so only a host predecessor can anchor the page.
    pub async fn number_fill_entries_later(
        &self,
        session_ref: &str,
        lineage: &str,
        from: u64,
        through: u64,
    ) -> Result<Vec<super::entries::Entry>, Error> {
        let (found, read, previous) = self.snapshot(session_ref, |tx| {
            let mut found = tx.number_fill_entries(lineage, from, through)?;
            let previous: Option<String> = tx.tx.query_row(
                "SELECT mid FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal<?3 AND origin='host' ORDER BY ordinal DESC LIMIT 1",
                params![session_ref, lineage, sql_i64(from)?], |row| row.get(0),
            ).optional()?;
            let read = tx.body_read(&mut found)?;
            Ok((found, read, previous))
        })?;
        Ok(super::entries::fill_run_bodies_later(found, read, previous).await?)
    }

    pub(crate) fn number_fill_page_fallbacks(&self) -> u64 {
        self.content.number_fill_pages.fallbacks()
    }

    /// The sessions whose fill may have work: every live session with rows whose stored
    /// fill isn't finished, or was finished on another history line than its current one.
    #[track_caller]
    pub(crate) fn number_fill_sessions(&self) -> Result<Vec<String>, Error> {
        let _timing = super::WriterTiming::new("");
        Ok(self.db.with_conn(|c| {
            let mut query = c.prepare(
                "SELECT s.session_ref FROM harness_runner_session s
                 WHERE json_extract(s.record,'$.expired_at') IS NULL
                   AND EXISTS(SELECT 1 FROM harness_runner_message_numbers n WHERE n.session_ref=s.session_ref)
                   AND NOT EXISTS(SELECT 1 FROM harness_runner_number_fill f WHERE f.session_ref=s.session_ref
                       AND f.lineage=json_extract(s.record,'$.lineage') AND f.state<>'filling')
                 ORDER BY s.session_ref",
            )?;
            let sessions = query
                .query_map([], |row| row.get::<_, String>(0))?
                .collect();
            sessions
        })?)
    }
}
