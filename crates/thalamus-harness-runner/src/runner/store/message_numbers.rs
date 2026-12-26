//! Each message's part numbers, kept beside the runner's message index.
//!
//! Every part the model sees has a number, given by position: one above the numbered
//! part before it, from the session's first message (a session moved here from another
//! host numbers the messages after its move's cut from above the checkpoint its provider
//! gave, `crate::neutral::number_session`). A read of old history must give each message
//! the numbers a read of the whole session would. This table holds, for each message of
//! the session's current history line, the lowest and highest number its parts take, or
//! nulls when none of its parts takes one, so such a read needs no other message's body.
//!
//! A row is written when its message is taken in, in the same write that indexes it
//! ([`Tx::append_decoded_entries`]): the message is mapped on its own by its host's entry
//! codec ([`super::entry_codec::EntryCodec::numbered_parts`]) and its numbers follow the
//! row of the message before it. A message whose previous message has no row (one taken
//! in before this table existed, or below a cut) gets none; the rows of a session's
//! window are then written from the numbers the runner gives the window when it maps it
//! for a model request ([`Tx::seed_message_numbers`]), and the messages after it follow
//! those.
//!
//! The table is keyed as the lifetime message index is, by the session and the
//! message's ordinal on its line, and is cut back the same way: an undo in place deletes
//! the rows from its cut on ([`Tx::truncate_line`]), a move to a new line deletes the rows
//! of the messages the new line doesn't hold ([`Tx::forget_numbers_off_line`]). A row
//! names its message's id, so a row left at an ordinal another message now holds is
//! never taken for that message.
use super::*;
use crate::sqlite_integer::{optional_sql_i64, read_optional_u64, read_u64, sql_i64};

/// A message's numbers: the lowest and highest its parts take, or `None` when none of
/// its parts takes one.
pub type Numbers = Option<(u64, u64)>;

/// What the table holds for a message the runner mapped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stored {
    /// The runner's index doesn't hold the message.
    NotIndexed,
    /// The index holds it, the table has no row for it yet.
    NoRow,
    Row(Numbers),
}

/// The result of searching one monotonically numbered stretch of the current line.
pub(crate) enum NumberLookup {
    Found(u64, String),
    Absent,
    Filling,
}

impl Tx<'_> {
    /// After a move's cut, the first part takes the provider's checkpoint plus one.
    /// The cut message itself keeps its positional numbers for readers. The
    /// background job that fills missing numbers may restore its row before
    /// intake writes anything after the cut.
    pub(super) fn numbers_before_append(
        &self,
        ordinal: u64,
        last: Option<&str>,
    ) -> rusqlite::Result<Option<u64>> {
        if let Some(last) = last {
            let checkpoint = self
                .tx
                .prepare_cached(
                    "SELECT CASE WHEN json_extract(views,'$.moved.through')=?2 \
                 THEN json_extract(views,'$.moved.checkpoint') END \
                 FROM runner_compaction_session WHERE session_ref=?1 AND json_valid(views)",
                )?
                .query_row(params![self.session_ref, last], |row| {
                    read_optional_u64(row, 0)
                })
                .optional()?
                .flatten();
            if checkpoint.is_some() {
                return Ok(checkpoint);
            }
        }
        self.numbers_through(ordinal, last)
    }

    pub(crate) fn count_numbered_parts(
        &self,
        codec: &dyn super::entry_codec::EntryCodec,
        value: &serde_json::Value,
        mid: &str,
        written_at: u64,
    ) -> rusqlite::Result<Option<u64>> {
        if codec.profile() == crate::compaction::OPENCODE2_SERIALIZER_PROFILE
            && value["type"] == "assistant"
        {
            let omitted =
                crate::neutral::store::recorded_for_message(self.tx, self.session_ref, mid)?;
            if !omitted.is_empty() {
                let known = crate::neutral::Known {
                    omitted: [(mid.to_owned(), omitted)].into(),
                    ..Default::default()
                };
                return Ok(super::entry_codec::opencode2::count_numbered_parts(
                    value, &known,
                ));
            }
        }
        Ok(codec.numbered_parts(value, mid, written_at))
    }

    /// Find the message carrying `tag` between index ordinals `first` and `last`.
    /// The caller holds one read transaction for the entire lookup, so a rewrite cannot
    /// move its rows between probes. Binary search costs logarithmically many probes in
    /// the stretch's messages, plus the empty-number runs it crosses: an empty midpoint
    /// uses the ordinal-key predecessor query to find its last numbered row.
    pub(crate) fn message_holding_number(
        &self,
        lineage: &str,
        first: u64,
        last: u64,
        tag: u64,
    ) -> rusqlite::Result<NumberLookup> {
        let state = self.number_fill_state()?.filter(|s| s.lineage == lineage);
        let checked = |at| {
            state
                .as_ref()
                .is_none_or(|s| s.checked || s.filled || s.start.is_none_or(|start| at >= start))
        };
        let unknown = self.numbers_unknown(lineage)?;
        let (mut left, mut right) = (first, last);
        // Unknown stretches have no rows to search, but their bounding checkpoints
        // still tell which side can hold a number outside their refused range.
        for stretch in unknown
            .iter()
            .filter(|s| s.first <= last && s.last >= first)
        {
            if tag <= stretch.low {
                right = right.min(stretch.first - 1);
            } else if tag > stretch.high {
                left = left.max(stretch.last + 1);
            } else {
                return Ok(NumberLookup::Filling);
            }
        }
        while left <= right {
            let middle = left + (right - left) / 2;
            let Some((mid, numbers)) = self.message_number_row(middle)? else {
                return Ok(NumberLookup::Filling);
            };
            if !checked(middle) || self.entry_mid(lineage, middle)?.as_ref() != Some(&mid) {
                return Ok(NumberLookup::Filling);
            }
            let Some((low, high)) = numbers else {
                let previous: Option<(u64, u64)> = self
                    .tx
                    .query_row(
                        "SELECT ordinal, high FROM harness_runner_message_numbers
                     WHERE session_ref=?1 AND ordinal>=?2 AND ordinal<?3 AND high IS NOT NULL
                     ORDER BY ordinal DESC LIMIT 1",
                        params![self.session_ref, sql_i64(left)?, sql_i64(middle)?],
                        |r| Ok((read_u64(r, 0)?, read_u64(r, 1)?)),
                    )
                    .optional()?;
                let from = previous.map_or(left, |(at, _)| at);
                let held: u64 = self.tx.query_row(
                    "SELECT COUNT(*) FROM harness_runner_message_numbers
                     WHERE session_ref=?1 AND ordinal>=?2 AND ordinal<=?3",
                    params![self.session_ref, sql_i64(from)?, sql_i64(middle)?],
                    |r| read_u64(r, 0),
                )?;
                if held != middle - from + 1 || !checked(from) {
                    return Ok(NumberLookup::Filling);
                }
                if let Some((at, _)) = previous.filter(|(_, high)| tag <= *high) {
                    right = at;
                } else {
                    left = middle + 1;
                }
                continue;
            };
            if tag < low {
                right = middle - 1;
            } else if tag > high {
                left = middle + 1;
            } else {
                return Ok(NumberLookup::Found(middle, mid));
            }
        }
        Ok(NumberLookup::Absent)
    }

    /// The highest number this table gives any message of the session's current line, or
    /// `None` when no row has one: the highest number a request of the line can have
    /// shown, whether or not that request asked the module.
    pub fn highest_given(&self) -> rusqlite::Result<Option<u64>> {
        self.highest_given_from(0)
    }

    /// [`Self::highest_given`] over the messages from ordinal `first` on. It reads only
    /// their rows: a switch whose closed messages stay in sealed files must not get slower
    /// with their count.
    pub(crate) fn highest_given_from(&self, first: u64) -> rusqlite::Result<Option<u64>> {
        let high: Option<i64> = self.tx.query_row(
            "SELECT max(high) FROM harness_runner_message_numbers WHERE session_ref=?1 AND ordinal>=?2",
            params![self.session_ref, sql_i64(first)?],
            |r| r.get(0),
        )?;
        Ok(high.map(|high| u64::try_from(high).unwrap_or(0)))
    }

    /// The highest part number given through the message at `ordinal` on the session's
    /// line, as the table says, or `None` when the table can't say. `mid` is that
    /// message's id when the caller knows it (the line's newest entry); without it, the
    /// row's own id must be the one the lifetime index puts at `ordinal`. The ordinal
    /// before the line's first message (0, or a border's) has no row: the numbers given
    /// through it are the ones the line starts above.
    ///
    /// A message without numbered parts says nothing of the count, so the rows before
    /// it are read back to the newest one with a number, which must follow it with no
    /// row missing. That reads the run of such messages, never more.
    pub(crate) fn numbers_through(
        &self,
        ordinal: u64,
        mid: Option<&str>,
    ) -> rusqlite::Result<Option<u64>> {
        if ordinal == 0 {
            return Ok(Some(self.numbering_start()?.1));
        }
        if let Some(above) = self.numbers_resume_above(ordinal, mid)? {
            return Ok(Some(above));
        }
        let row: Option<(String, Option<u64>)> = self
            .tx
            .prepare_cached("SELECT mid, high FROM harness_runner_message_numbers WHERE session_ref=?1 AND ordinal=?2")?
                .query_row(params![self.session_ref, sql_i64(ordinal)?],
                |r| Ok((r.get(0)?, read_optional_u64(r, 1)?)),
            )
            .optional()?;
        let Some((stored, high)) = row else {
            let (before, floor) = self.numbering_start()?;
            return Ok((ordinal == before).then_some(floor));
        };
        let names_it = match mid {
            Some(mid) => stored == mid,
            None => self.tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM harness_runner_message_index WHERE session_ref=?1 AND mid=?2 AND ordinal=?3)")?
                .query_row(params![self.session_ref, stored, sql_i64(ordinal)?],
                |r| r.get(0),
            )?,
        };
        if !names_it {
            return Ok(None);
        }
        if high.is_some() {
            return Ok(high);
        }
        let (from, through): (u64, u64) = self
            .tx
            .prepare_cached(
                "SELECT ordinal, high FROM harness_runner_message_numbers
                 WHERE session_ref=?1 AND ordinal<?2 AND high IS NOT NULL
                 ORDER BY ordinal DESC LIMIT 1",
            )?
            .query_row(params![self.session_ref, sql_i64(ordinal)?], |r| {
                Ok((read_u64(r, 0)?, read_u64(r, 1)?))
            })
            .optional()?
            .map_or_else(|| self.numbering_start(), Ok)?;
        let held: u64 = self.tx.prepare_cached("SELECT COUNT(*) FROM harness_runner_message_numbers WHERE session_ref=?1 AND ordinal>?2 AND ordinal<=?3")?
            .query_row(params![self.session_ref, sql_i64(from)?, sql_i64(ordinal)?],
            |r| read_u64(r, 0),
        )?;
        Ok((held == ordinal - from).then_some(through))
    }

    /// The number the parts after the message at `ordinal` start above when it is still the
    /// newest one a move brought here in use: it can be higher than that message's own
    /// ([`crate::neutral::views::Views::resumes_above`]).
    fn numbers_resume_above(
        &self,
        ordinal: u64,
        mid: Option<&str>,
    ) -> rusqlite::Result<Option<u64>> {
        let above: Option<Option<u64>> = self
            .tx
            .prepare_cached(
                "SELECT json_extract(c.views,'$.translated_seed.tag_floor')
                 FROM runner_compaction_session c JOIN harness_runner_message_numbers n
                   ON n.session_ref=c.session_ref AND n.ordinal=?2
                 WHERE c.session_ref=?1 AND json_valid(c.views)
                   AND (json_type(c.views,'$.border')='object'
                        OR json_type(c.views,'$.moved') IS NULL)
                   AND json_extract(c.views,'$.translated_seed.tail_ordinal')=?2
                   AND json_extract(c.views,'$.translated_seed.tail_mid')=n.mid
                   AND (?3 IS NULL OR n.mid=?3)",
            )?
            .query_row(params![self.session_ref, sql_i64(ordinal)?, mid], |row| {
                read_optional_u64(row, 0)
            })
            .optional()?;
        Ok(above.flatten())
    }

    /// Where the session's numbering starts: the ordinal just before its first message, and
    /// the highest part number given up to there. Both are 0 unless the chat was imported
    /// or its closed messages are in sealed files.
    fn numbering_start(&self) -> rusqlite::Result<(u64, u64)> {
        Ok(self
            .tx
            .prepare_cached(
                "SELECT json_extract(views,'$.border.ordinal'), json_extract(views,'$.import_tag_floor')
                 FROM runner_compaction_session WHERE session_ref=?1 AND json_valid(views)",
            )?
            .query_row([self.session_ref], |row| {
                Ok((
                    read_optional_u64(row, 0)?.unwrap_or(0),
                    read_optional_u64(row, 1)?.unwrap_or(0),
                ))
            })
            .optional()?
            .unwrap_or_default())
    }

    /// Store the numbers of message `mid`, taken in at `ordinal`: its `count` numbered
    /// parts follow `through`, the highest number given before it. Answers the highest
    /// number given through it, for the message after it. Without either, the message
    /// gets no row (one left there by a removed message is deleted), and neither does
    /// the message after it.
    pub(super) fn put_message_numbers(
        &self,
        ordinal: u64,
        mid: &str,
        through: Option<u64>,
        count: Option<u64>,
    ) -> rusqlite::Result<Option<u64>> {
        let imported = self.imported_message_numbers(mid)?;
        let (numbers, next) = if let Some(numbers) = imported {
            (numbers, numbers.map(|(_, high)| high).or(through))
        } else if let (Some(through), Some(count)) = (through, count) {
            (
                (count > 0).then(|| (through + 1, through + count)),
                Some(through + count),
            )
        } else {
            self.tx.prepare_cached("DELETE FROM harness_runner_message_numbers WHERE session_ref=?1 AND ordinal=?2")?
                .execute(params![self.session_ref, sql_i64(ordinal)?],
            )?;
            return Ok(None);
        };
        self.tx.prepare_cached("INSERT OR REPLACE INTO harness_runner_message_numbers(session_ref,ordinal,mid,low,high) VALUES (?1,?2,?3,?4,?5)")?
            .execute(params![
                self.session_ref,
                sql_i64(ordinal)?,
                mid,
                optional_sql_i64(numbers.map(|(low, _)| low))?,
                optional_sql_i64(numbers.map(|(_, high)| high))?
            ],
        )?;
        Ok(next)
    }

    pub(super) fn imported_message_numbers(&self, mid: &str) -> rusqlite::Result<Option<Numbers>> {
        imported_numbers(self.tx, self.session_ref, mid, self.imported)
    }

    /// What the table holds for each of `mids`, found by the ordinal the lifetime index
    /// gives each.
    pub fn message_numbers(&self, mids: &[&str]) -> rusqlite::Result<Vec<Stored>> {
        let mut index = self.tx.prepare_cached(
            "SELECT ordinal FROM harness_runner_message_index WHERE session_ref=?1 AND mid=?2",
        )?;
        let mut numbers = self.tx.prepare_cached(
            "SELECT mid, low, high FROM harness_runner_message_numbers WHERE session_ref=?1 AND ordinal=?2",
        )?;
        let mut out = Vec::with_capacity(mids.len());
        for mid in mids {
            let Some(ordinal) = index
                .query_row(params![self.session_ref, mid], |r| read_u64(r, 0))
                .optional()?
            else {
                out.push(Stored::NotIndexed);
                continue;
            };
            let row: Option<(String, Option<u64>, Option<u64>)> = numbers
                .query_row(params![self.session_ref, sql_i64(ordinal)?], |r| {
                    Ok((
                        r.get(0)?,
                        read_optional_u64(r, 1)?,
                        read_optional_u64(r, 2)?,
                    ))
                })
                .optional()?;
            out.push(match row {
                Some((stored, low, high)) if stored == *mid => Stored::Row(low.zip(high)),
                _ => Stored::NoRow,
            });
        }
        Ok(out)
    }

    /// Store the numbers `mapped` gives messages of line `lineage`, numbers the runner
    /// gave them mapping its window, oldest first. A message the line doesn't hold is
    /// skipped. Rows already there for the same message are kept unless `overwrite`. The
    /// line's other entries between the oldest and newest of them are messages that
    /// mapping leaves out of the entries (entries the runner wrote itself, a host's own
    /// markers): they take no number, and get rows saying so, so the messages after them
    /// can follow. Answers how many rows were written.
    pub fn seed_message_numbers(
        &self,
        lineage: &str,
        mapped: &[(String, Numbers)],
        overwrite: bool,
    ) -> rusqlite::Result<usize> {
        seed_message_numbers(
            self.tx,
            self.session_ref,
            lineage,
            mapped,
            overwrite,
            self.imported,
        )
    }
}

#[cfg(test)]
mod import_tests;

fn imported_numbers(
    conn: &rusqlite::Connection,
    session_ref: &str,
    mid: &str,
    imported: bool,
) -> rusqlite::Result<Option<Numbers>> {
    if imported {
        super::super::import::store::range(conn, session_ref, mid)
    } else {
        Ok(None)
    }
}

/// Seed from an existing store transaction, including one that records
/// the omission decisions and outbox update that changed these numbers.
pub(crate) fn seed_message_numbers(
    conn: &rusqlite::Connection,
    session_ref: &str,
    lineage: &str,
    mapped: &[(String, Numbers)],
    overwrite: bool,
    imported: bool,
) -> rusqlite::Result<usize> {
    let mut at = Vec::with_capacity(mapped.len());
    let mut index = conn.prepare_cached(
        "SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND mid=?3",
    )?;
    for (mid, numbers) in mapped {
        if let Some(ordinal) = index
            .query_row(params![session_ref, lineage, mid], |row| read_u64(row, 0))
            .optional()?
        {
            at.push((ordinal, mid.as_str(), *numbers));
        }
    }
    at.sort_by_key(|(ordinal, ..)| *ordinal);
    let (Some(oldest), Some(newest)) = (at.first().map(|a| a.0), at.last().map(|a| a.0)) else {
        return Ok(0);
    };
    let mapped_at: std::collections::BTreeSet<u64> = at.iter().map(|a| a.0).collect();
    let others: Vec<(u64, String)> = {
        let mut query = conn.prepare(
                "SELECT ordinal, mid FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal>?3 AND ordinal<?4 ORDER BY ordinal",
            )?;
        let rows = query
            .query_map(
                params![session_ref, lineage, sql_i64(oldest)?, sql_i64(newest)?],
                |r| Ok((read_u64(r, 0)?, r.get(1)?)),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.into_iter()
            .filter(|(ordinal, _)| !mapped_at.contains(ordinal))
            .collect()
    };
    let replace = "INSERT OR REPLACE INTO harness_runner_message_numbers(session_ref,ordinal,mid,low,high) VALUES (?1,?2,?3,?4,?5)";
    let seed = "INSERT INTO harness_runner_message_numbers(session_ref,ordinal,mid,low,high) VALUES (?1,?2,?3,?4,?5)
             ON CONFLICT(session_ref,ordinal) DO UPDATE SET mid=excluded.mid, low=excluded.low, high=excluded.high
              WHERE mid<>excluded.mid";
    let mut written = 0;
    let rows = at
        .iter()
        .map(|(ordinal, mid, numbers)| (*ordinal, *mid, *numbers))
        .chain(
            others
                .iter()
                .map(|(ordinal, mid)| (*ordinal, mid.as_str(), None)),
        );
    for (ordinal, mid, numbers) in rows {
        let recorded = imported_numbers(conn, session_ref, mid, imported)?;
        let numbers = recorded.unwrap_or(numbers);
        written += conn.execute(
            if overwrite || recorded.is_some() {
                replace
            } else {
                seed
            },
            params![
                session_ref,
                sql_i64(ordinal)?,
                mid,
                optional_sql_i64(numbers.map(|(low, _)| low))?,
                optional_sql_i64(numbers.map(|(_, high)| high))?
            ],
        )?;
    }
    Ok(written)
}

impl Tx<'_> {
    /// Delete the row of message `mid`, found by the ordinal the lifetime index gives it.
    /// Answers how many rows went.
    pub(crate) fn forget_message_numbers(&self, mid: &str) -> rusqlite::Result<usize> {
        self.tx.execute(
            "DELETE FROM harness_runner_message_numbers WHERE session_ref=?1 AND mid=?2
             AND ordinal=(SELECT ordinal FROM harness_runner_message_index WHERE session_ref=?1 AND mid=?2)",
            params![self.session_ref, mid],
        )
    }

    /// Every row the table holds for the session, by ordinal: its message and numbers.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn message_number_rows(&self) -> rusqlite::Result<Vec<(u64, String, Numbers)>> {
        let mut query = self.tx.prepare(
            "SELECT ordinal, mid, low, high FROM harness_runner_message_numbers WHERE session_ref=?1 ORDER BY ordinal",
        )?;
        let rows = query
            .query_map([self.session_ref], |r| {
                let (low, high): (Option<u64>, Option<u64>) =
                    (read_optional_u64(r, 2)?, read_optional_u64(r, 3)?);
                Ok((read_u64(r, 0)?, r.get(1)?, low.zip(high)))
            })?
            .collect();
        rows
    }

    /// Replace the numbers of the row at `ordinal`, or delete every row of the session
    /// with `None`, as a store from before the table (or a wrong row) would hold them.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn alter_message_numbers(&self, at: Option<(u64, Numbers)>) -> rusqlite::Result<usize> {
        match at {
            Some((ordinal, numbers)) => self.tx.execute(
                "UPDATE harness_runner_message_numbers SET low=?3, high=?4 WHERE session_ref=?1 AND ordinal=?2",
                params![
                    self.session_ref,
                    sql_i64(ordinal)?,
                    optional_sql_i64(numbers.map(|(low, _)| low))?,
                    optional_sql_i64(numbers.map(|(_, high)| high))?
                ],
            ),
            None => self.tx.execute(
                "DELETE FROM harness_runner_message_numbers WHERE session_ref=?1",
                [self.session_ref],
            ),
        }
    }
}
