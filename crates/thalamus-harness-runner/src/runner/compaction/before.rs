//! A provider's `session.entries` read that needs entries from before the session's
//! window, answered by reading only those entries from the host instead of the session's
//! whole transcript.
//!
//! The window (the messages after the applied view's cut) answers most reads. A read
//! naming messages or part numbers from before the cut, or starting before it, would
//! otherwise read and map every message the session holds, thousands of them to serve
//! one. The commonest such reads reach back to just the cut's own message: the newest
//! summary ends there, and a provider reads it, or pages from it on, whenever it sets a
//! session up. Here the runner finds the entries a read needs in its own index, reads
//! just those messages from the host, and maps each one exactly as the whole-transcript
//! read maps it, so the answer is the same bytes:
//!
//! - its ordinal is the one the whole-transcript read gives it. The runner's index holds
//!   the host's messages in the host's order, and besides them any entry the runner wrote
//!   itself (origin `runner`: an older build stored each send delivered with a tool
//!   result as an entry of its own). The host's transcript doesn't hold those, so the
//!   mapping neither numbers nor serves them; such a send reaches the provider on the
//!   tool part of the call it rode instead. A message's ordinal is therefore its index
//!   ordinal less the number of runner-written entries the index holds before it on the
//!   session's line ([`Line`]), and a runner-written entry is never served. On OpenCode 2
//!   the host's history also holds messages a restart left behind (the reply it cut off
//!   and the module's resume prompt), which the index never took in but the
//!   whole-transcript read numbers: each is placed by its id and counted in, and is
//!   served, read from the host, as the window served it. The cut's
//!   ordinal, which the window knows, is checked against the one the index gives it so;
//! - the runner's own facts about it (whether a module's send delivered it, the view a
//!   reply was written under, the sends delivered with a tool's result) are read for
//!   the messages read, as the whole-transcript read reads them for every message;
//! - a tool call whose result the host stores in a later message (Pi stores each result in
//!   a message of its own, Claude Code all of an answer's in the message after it) takes
//!   its result from that later message: one of the window's messages, already read, when
//!   the call is the cut's, otherwise read too;
//! - its part numbers are the ones the whole-transcript read gives it, which numbers
//!   every part of the session in order. The runner's numbers table
//!   (`store::message_numbers`) holds, for each message, the lowest and highest number
//!   its parts take: the message's parts, mapped from its body, are numbered from that
//!   row's lowest number, and the count of its numbered parts must be the row's span. A
//!   message with no row yet (its old history isn't filled yet, [`super::number_fill`])
//!   makes the read ask the fill to serve this session first and wait for the row, at
//!   most [`super::number_fill::NUMBERS_WAIT`]; past that the read is refused as one to
//!   ask again. A row whose span doesn't fit the mapped message is never served: the
//!   session's rows from that message down are deleted and filled again, and the read
//!   waits for them as for any missing row. A read naming part numbers (`tags`) first
//!   uses numbers requests recorded, then searches the table within each numbering
//!   stretch for numbers no request showed.
//!
//! The window itself doesn't change: model requests still render from the messages
//! after the cut. Only the read's answer holds the entries before it.
//!
//! A message is read as the row the whole-transcript read maps: the host's own message
//! (OpenCode 2), the harness's stored message (Pi), or, on Claude Code, whose host serves a
//! message as the body a model request carried, its row from the session file's journal
//! ([`super::super::host::Host::transcript_rows`]).
//!
//! A message in a stretch of history whose part numbers can't be placed (counting them
//! doesn't land on the checkpoint above, or one of its messages can't be counted:
//! `store::number_unknown`) is served with its numbered parts carrying no number and the
//! entry marked `numbers_unknown`, to a provider that declared it takes such entries; to
//! any other provider the read is refused `numbers_unknown`. A read naming one of those
//! numbers is refused by name.
//!
//! Whenever anything else can't be established, the read is refused ([`NotRead::Failed`]):
//! as one to ask again later when the store or the host couldn't be read just now, or
//! because the runner's index and the host's history disagree. No provider read falls
//! back to reading the whole transcript.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::RangeInclusive;

use cortexkit_role_compaction::read::{Entry, ReadRequest, Select};
use serde_json::Value;

use super::{span, tagged, Runner, SessionRecord};
use crate::neutral::serve::{before_window, page_ends_within, Before};
use crate::neutral::views::WindowBase;
use crate::runner::closed::read::Named;
use crate::runner::harness_move::border::Border;
use thalamus_harness_archive::{ClosedRow, Numbered};

/// How many entries an `after` read takes at most from the index at a time: one more
/// than the read's own count, so the page knows whether another entry follows it, but
/// never more than this.
const PAGE: u64 = 64;

/// How many messages are asked of the host at once.
const READS_AT_ONCE: usize = 4;

/// The window a read before it is answered beside, as the call already read it.
pub(super) struct Window<'a> {
    /// Its entries, numbered.
    pub entries: &'a [Entry],
    /// The host's messages they were mapped from, as the host served them.
    pub rows: &'a [crate::runner::store::harness_content::Row],
    /// Its cut.
    pub base: &'a WindowBase,
}

impl Window<'_> {
    /// The id of the window's entry at `ordinal`, and the message it was mapped from.
    fn message_at(&self, ordinal: u64) -> Option<(String, Value)> {
        let mid = &self
            .entries
            .iter()
            .find(|entry| entry.ordinal == ordinal)?
            .mid;
        let row = self.rows.iter().find(|row| row["id"] == mid.as_str())?;
        Some((mid.clone(), Value::clone(row)))
    }
}

/// What a read before the window is answered from.
pub(super) struct ReadBefore {
    /// The entries the read needs from before the window, oldest first, then the
    /// window's: answered as if they were the whole transcript, they give the answer
    /// the whole transcript gives.
    pub entries: Vec<Entry>,
    /// How many messages were read from the host for them.
    pub messages: usize,
}

/// Why a read couldn't be answered from the entries it needs before the window alone.
type Why = &'static str;
type ListRows<'a> = dyn Fn(&[String]) -> Result<HashMap<String, Value>, Why> + Sync + 'a;

/// Why a read before the window wasn't answered from the messages it names.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum NotRead {
    /// Something other than the messages' part numbers can't be established: the read is
    /// refused, and the caller logs why. [`passing`] tells a cause a later attempt can
    /// cure (the store or the host unreadable for now) from one it can't (the runner's
    /// index and the host's history disagree).
    Failed(Why),
    /// A message the read needs has no part-number row yet, and the fill of the session's
    /// old part numbers didn't give it one in time: the read is refused, to be asked
    /// again.
    Filling,
    /// The read reaches a stretch of the session's history whose part numbers can't be
    /// placed ([`crate::runner::store::number_unknown`]): it names some of those numbers
    /// (`tags`), or would return an entry of the stretch to a provider that didn't
    /// declare it takes entries without their numbers.
    NumbersUnknown { tags: Option<Vec<u64>> },
    /// The read needs a message at or below the border of a chat whose closed messages are in
    /// sealed files, and they can't be read ([`crate::runner::closed::read`]).
    Sealed(crate::runner::Refusal),
    /// The read doesn't decode as one this runner answers: the caller's error.
    Invalid(cortexkit_role_compaction::wire::Refusal),
}

impl From<Why> for NotRead {
    fn from(why: Why) -> Self {
        Self::Failed(why)
    }
}

/// The causes of a failed read a later attempt can cure: the runner's store or the
/// session's host couldn't be read just now. Every other cause is the runner's index and
/// the host's history disagreeing, which reading again doesn't change.
const PASSING: &[Why] = &[
    INDEX_UNREADABLE,
    NUMBERS_UNREADABLE,
    FACTS_UNREADABLE,
    NO_HOST,
    HOST_NOT_RUNNING,
    HOST_UNREADABLE,
    HARNESS_STORE_UNREADABLE,
    HARNESS_STORE_STOPPED,
];

/// What a group read does with a message that the host doesn't give it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Lacking {
    /// It refuses the read.
    Refuses,
    /// It answers without the message, if the host doesn't hold it.
    LeftOut,
    /// It answers without the message, also if the host couldn't read it.
    LeftOutUnread,
}

const INDEX_UNREADABLE: Why = "the runner's index is unreadable";
const NUMBERS_UNREADABLE: Why = "the runner's numbers table is unreadable";
const FACTS_UNREADABLE: Why = "the runner's facts about the messages are unreadable";
const NO_HOST: Why = "the session has no host";
const HOST_NOT_RUNNING: Why = "the session's host isn't running";
const HOST_UNREADABLE: Why = "the host's messages are unreadable";
const HARNESS_STORE_UNREADABLE: Why = "the harness's store is unreadable";
const HARNESS_STORE_STOPPED: Why = "the harness's store read stopped";
/// A message a restart left behind was written well apart from the entries its id
/// places it between ([`Runner::index_line`]).
const OUT_OF_PLACE: Why =
    "a message a restart left behind was written apart from the entries its id places it between";
/// How far apart, in milliseconds, a left-behind message and the entries its id places it
/// between may have been written. Messages written within milliseconds of each other can
/// be indexed with their ids swapped; a minute apart, they can't.
const OUT_OF_PLACE_MS: u64 = 60_000;

/// Whether a read refused for `why` may be answered when it is tried again later.
pub(super) fn passing(why: Why) -> bool {
    PASSING.contains(&why)
}

/// `entry`, mapped from a message of a stretch whose part numbers can't be placed, as it
/// is served to a provider that takes such entries: its parts carry no number, its
/// checksum is over the parts as served, and, when one of its parts is of a numbered kind,
/// it is marked `numbers_unknown`. An entry with no such part is served as any other.
pub(in crate::runner) fn marked(mut entry: Entry) -> Entry {
    if crate::neutral::numbered_parts(&entry) == 0 {
        crate::neutral::number(0, std::slice::from_mut(&mut entry));
        return entry;
    }
    for part in &mut entry.parts {
        part.tag = None;
    }
    entry.digest = cortexkit_role_compaction::read::entry_digest(
        entry.role.clone(),
        entry.notice.as_ref(),
        &entry.parts,
    );
    entry.numbers_unknown = true;
    entry
}

/// `entry`, mapped from a message a restart left behind ([`LeftBehind`]), as the window
/// served it: the module marks every part of such a message omitted, so none takes a
/// number, and the entry is numbered only to set its checksum. One with a part to number
/// is refused: no table keeps the numbers the window gave it.
pub(in crate::runner) fn left_behind_numbered(mut entry: Entry) -> Result<Entry, Why> {
    if crate::neutral::numbered_parts(&entry) != 0 {
        return Err("a message a restart left behind has parts the window numbered");
    }
    crate::neutral::number(0, std::slice::from_mut(&mut entry));
    Ok(entry)
}

/// The lowest and highest part numbers requests recorded for a message, if any did.
type Recorded = Option<(u64, u64)>;

/// How long a read waiting for the fill lets pass before it asks again a fill that
/// stopped without giving the row it waits for.
const RECHECK: std::time::Duration = std::time::Duration::from_millis(100);

/// A read's wait for the fill of its session's old part numbers.
#[derive(Default)]
pub(super) struct Waits {
    /// When the read stops waiting: [`super::number_fill::NUMBERS_WAIT`] after it first
    /// found a row missing.
    deadline: Option<tokio::time::Instant>,
    /// The read asked the fill for the session at least once.
    asked: bool,
}

/// `entry`, mapped and not numbered yet, numbered from its row's `numbers`: its numbered
/// parts take the numbers from the row's lowest on. `None` when their count isn't the
/// row's span (a row with no numbers fits only a message none of whose parts takes one).
pub(in crate::runner) fn numbered_by_row(
    mut entry: Entry,
    numbers: crate::runner::store::message_numbers::Numbers,
) -> Option<Entry> {
    let count = crate::neutral::numbered_parts(&entry);
    let below = match numbers {
        None if count == 0 => 0,
        Some((low, high)) if low >= 1 && high >= low && high - low + 1 == count => low - 1,
        _ => return None,
    };
    // Numbering also sets the entry's checksum, which covers its parts' numbers, so an
    // entry with no numbered part is numbered too.
    crate::neutral::number(below, std::slice::from_mut(&mut entry));
    Some(entry)
}

/// How the runner's index numbers the session's line up to the window's cut, against the
/// ordinals the whole-transcript read gives the same messages. The index numbers every
/// entry it holds, one after another; the whole-transcript read numbers only the host's
/// messages, which leave out the entries the runner wrote itself, and it numbers every
/// message the host lists, which includes the messages a restart left behind on
/// OpenCode 2 that the index never took in ([`LeftBehind`]). So the host message the
/// index holds at ordinal `i` takes `i` less the runner-written entries before it, plus
/// the left-behind messages before it.
pub(in crate::runner) struct Line {
    /// The cut's ordinal in the index.
    cut: u64,
    /// The index ordinals of the runner-written entries at or before the cut, lowest
    /// first.
    written: Vec<u64>,
    /// The left-behind messages before the cut, in the host's order.
    left: Vec<LeftBehind>,
    /// Point lookups made to distinguish actual messages from excluded control rows.
    pub(in crate::runner) placement_probes: usize,
}

/// A message the host lists on the session's history, and the whole-transcript read and
/// the window number as an entry, that the runner's index doesn't hold. OpenCode 2's
/// intake leaves out the messages a restart left behind (the session record's
/// `excluded_message_ids`: the reply a restart cut off and the module's resume prompt),
/// so the index numbers every message after one of them below the window's ordinal for
/// it. Such a message is placed by its id, right after the newest entry whose id sorts
/// below its own ([`crate::runner::store::Tx::highest_below`]): OpenCode lists a session's
/// messages in id order, and older entries (a moved session's history, messages swapped by
/// milliseconds) don't move it.
#[derive(Clone, Debug, PartialEq)]
struct LeftBehind {
    /// The index ordinal of the entry it sits just before.
    before: u64,
    /// Its message id.
    mid: String,
}

impl Line {
    /// The ordinal the whole-transcript read gives the index's entry at `indexed`, at or
    /// before the cut. `None` for a runner-written entry, which that read doesn't hold, and
    /// for an entry after the cut, which this line doesn't count up to.
    pub(in crate::runner) fn mapped(&self, indexed: u64) -> Option<u64> {
        if indexed > self.cut {
            return None;
        }
        let before = self.written.partition_point(|&written| written < indexed);
        if self.written.get(before) == Some(&indexed) {
            return None;
        }
        let left = self.left.partition_point(|left| left.before <= indexed);
        Some(indexed - before as u64 + left as u64)
    }

    /// The ordinal the whole-transcript read gives the `n`th left-behind message: one
    /// below the entry it sits before, less the other left-behind messages before that
    /// entry and after it.
    fn left_ordinal(&self, n: usize) -> u64 {
        let left = &self.left[n];
        let written = self
            .written
            .partition_point(|&written| written < left.before);
        left.before - written as u64 + n as u64
    }

    /// The ordinal the whole-transcript read gives left-behind message `mid`, when it is
    /// one before the cut.
    fn left_behind(&self, mid: &str) -> Option<u64> {
        let n = self.left.iter().position(|left| left.mid == mid)?;
        Some(self.left_ordinal(n))
    }

    /// The left-behind message the whole-transcript read gives ordinal `mapped`, if any.
    pub(in crate::runner) fn left_at(&self, mapped: u64) -> Option<&str> {
        (0..self.left.len())
            .find(|&n| self.left_ordinal(n) == mapped)
            .map(|n| self.left[n].mid.as_str())
    }

    /// The index ordinal of the host message the whole-transcript read gives ordinal
    /// `mapped`, at or before the cut's: each left-behind message before it moves it one
    /// back, and each runner-written entry at or before it one further on. `None` for a
    /// left-behind message, which the index doesn't hold.
    pub(in crate::runner) fn indexed(&self, mapped: u64) -> Option<u64> {
        if self.left_at(mapped).is_some() {
            return None;
        }
        let mut at = self.without_left_behind(mapped);
        for &written in &self.written {
            if written > at {
                break;
            }
            at += 1;
        }
        Some(at)
    }

    /// The newest compaction ordinal, including leftovers after the last indexed row.
    pub(in crate::runner) fn closed_end(&self, last: u64) -> u64 {
        let written = self.written.partition_point(|&at| at <= last);
        let left = self
            .left
            .partition_point(|item| item.before <= last.saturating_add(1));
        last - written as u64 + left as u64
    }

    /// Runner-written rows have no compaction ordinal. Pair each one's index
    /// ordinal with the compaction ordinal of the next message, if there is one.
    pub(in crate::runner) fn written_positions(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.written.iter().enumerate().map(|(before, &indexed)| {
            let left = self.left.partition_point(|left| left.before <= indexed);
            (indexed - before as u64 + left as u64, indexed)
        })
    }

    /// `mapped`, an ordinal the whole-transcript read gives, less the left-behind messages
    /// it numbers below it.
    pub(super) fn without_left_behind(&self, mapped: u64) -> u64 {
        let left = (0..self.left.len())
            .filter(|&n| self.left_ordinal(n) < mapped)
            .count() as u64;
        mapped - left
    }

    /// The message the whole-transcript read gives ordinal `mapped`, at or before the
    /// cut's: a left-behind message by its id, any other read from the index.
    fn mid_at(
        &self,
        tx: &crate::runner::store::Tx<'_>,
        lineage: &str,
        mapped: u64,
    ) -> rusqlite::Result<Option<String>> {
        if let Some(mid) = self.left_at(mapped) {
            return Ok(Some(mid.to_owned()));
        }
        match self.indexed(mapped) {
            Some(at) => tx.entry_mid(lineage, at),
            None => Ok(None),
        }
    }

    /// The left-behind messages after ordinal `through`, in order: the index ordinal of the
    /// entry each sits before, its own ordinal and its id.
    pub(in crate::runner) fn left_after(&self, through: u64) -> Vec<(u64, u64, String)> {
        (0..self.left.len())
            .map(|n| {
                let left = &self.left[n];
                (left.before, self.left_ordinal(n), left.mid.clone())
            })
            .filter(|(_, ordinal, _)| *ordinal > through)
            .collect()
    }

    /// The message the whole-transcript read gives ordinal `mapped`, and the index ordinal
    /// of the first entry after it. `None` when the line holds no such message.
    pub(in crate::runner) fn next_after(
        &self,
        tx: &crate::runner::store::Tx<'_>,
        lineage: &str,
        mapped: u64,
    ) -> rusqlite::Result<Option<(String, u64)>> {
        if let Some(n) = (0..self.left.len()).find(|&n| self.left_ordinal(n) == mapped) {
            let left = &self.left[n];
            return Ok(Some((left.mid.clone(), left.before)));
        }
        let Some(at) = self.indexed(mapped) else {
            return Ok(None);
        };
        Ok(tx.entry_mid(lineage, at)?.map(|mid| (mid, at + 1)))
    }

    /// The ordinal the whole-transcript read gives message `mid` on this line: a
    /// left-behind message's own, else the one its index ordinal maps to. `None` when the
    /// index doesn't hold it at or before the cut, or holds it only as an entry the runner
    /// wrote.
    pub(in crate::runner) fn ordinal_of(
        &self,
        tx: &crate::runner::store::Tx<'_>,
        lineage: &str,
        mid: &str,
    ) -> rusqlite::Result<Option<u64>> {
        if let Some(ordinal) = self.left_behind(mid) {
            return Ok(Some(ordinal));
        }
        Ok(tx
            .entry_ordinal(lineage, mid)?
            .and_then(|at| self.mapped(at)))
    }
}

/// How a read naming part numbers (`tags`) numbers the messages up to a window's cut, as
/// far as the window's base, the session's move and the numbers requests recorded tell.
///
/// The whole transcript numbers every part one above the part before it, from 1. A
/// session moved here from another host is the exception
/// ([`crate::neutral::number_session`]): its moved history, up to the move's own cut,
/// keeps those positional numbers, and the parts after that cut are numbered from one
/// above the checkpoint its provider gave. The window's base records the highest number
/// up to its cut, so the cut's own message ends at the base's checkpoint; any other
/// message takes the numbers recorded for it by a request that showed it.
struct Numbering {
    /// The ordinal of the window's cut, and the highest number up to it.
    cut: u64,
    checkpoint: u64,
    /// On a session that moved here: the ordinal of the move's cut, at or before the
    /// window's, and the checkpoint its provider gave.
    moved: Option<(u64, u64)>,
    /// The highest number of the window's cut itself, when the parts after it start higher
    /// still ([`crate::neutral::views::Views::resumes_above`]).
    cut_high: Option<u64>,
}

impl Numbering {
    /// Whether the entry at `ordinal` is numbered up to the base's checkpoint, rather
    /// than by position in a moved history.
    fn below_checkpoint(&self, ordinal: u64) -> bool {
        self.moved.is_none_or(|(through, _)| ordinal > through)
    }

    /// `entry`, read on its own, numbered: the cut's own entry ends at the base's
    /// checkpoint, unless it ends a moved history; any other takes the numbers recorded
    /// for it. An entry with no part to number needs none.
    fn one(&self, entry: Entry, recorded: Recorded) -> Result<Entry, Why> {
        let mut entry = entry;
        crate::neutral::number(0, std::slice::from_mut(&mut entry));
        let Some((_, count)) = tagged(&entry) else {
            return Ok(entry);
        };
        let below = if entry.ordinal == self.cut && self.below_checkpoint(entry.ordinal) {
            self.cut_high
                .unwrap_or(self.checkpoint)
                .checked_sub(count)
                .ok_or("the window's checkpoint is below the cut message's own numbers")?
        } else {
            match recorded {
                Some((low, _)) => low - 1,
                None if self.below_checkpoint(entry.ordinal) => {
                    return Err("no request recorded the numbers of a message before the window")
                }
                None => {
                    return Err(
                        "no request recorded the numbers of a moved history's message before the window",
                    )
                }
            }
        };
        crate::neutral::number(below, std::slice::from_mut(&mut entry));
        self.check(&entry, recorded)?;
        Ok(entry)
    }

    /// [`Self::one`] for each of `read`.
    fn each(&self, read: Vec<(Entry, Recorded)>) -> Result<Vec<Entry>, Why> {
        read.into_iter()
            .map(|(entry, recorded)| self.one(entry, recorded))
            .collect()
    }
    /// Whether numbered `entry` carries the numbers recorded for it, when any were, and
    /// numbers the base leaves to the messages up to its cut: no higher than its
    /// checkpoint and, after a move's cut, above the provider's.
    fn check(&self, entry: &Entry, recorded: Recorded) -> Result<(), Why> {
        let Some((low, high)) = tagged(entry) else {
            return Ok(());
        };
        if recorded.is_some_and(|recorded| recorded != (low, high)) {
            return Err(
                "a message's recorded numbers don't fit its parts or the window's checkpoint",
            );
        }
        if self.below_checkpoint(entry.ordinal) {
            let floor = self.moved.map_or(0, |(_, provided)| provided);
            if low <= floor || high > self.checkpoint {
                return Err(
                    "a message's numbers lie outside those the window's base leaves before its cut",
                );
            }
        }
        Ok(())
    }
}

impl Runner {
    /// The entries `params`, a `session.entries` read that `window` couldn't answer,
    /// needs from before the window's cut, read from the host, followed by the window's
    /// own: see the module doc. `Err` says why the caller must refuse the read.
    pub(super) async fn read_before_window(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        params: &Value,
        window: &Window<'_>,
        declared: bool,
    ) -> Result<ReadBefore, NotRead> {
        let _span = span("read_before_window");
        let base = window.base;
        let invalid = |message| {
            NotRead::Invalid(cortexkit_role_compaction::wire::Refusal::invalid_params(
                "select", message,
            ))
        };
        let request: ReadRequest = cortexkit_role_compaction::wire::params(params.clone())
            .map_err(|_| invalid("the read doesn't decode"))?;
        // The same page ceilings as a read inside the window gets (`neutral::serve`).
        let request = crate::neutral::read::within_page_limits(request);
        let wanted = before_window(&request, window.entries, base)
            .ok_or_else(|| invalid("this runner doesn't know that selector"))?;
        // What the sealed files answer is read first; the index answers the rest.
        let border = self.border(session_ref)?;
        let (mut sealed, wanted) = match &border {
            Some(border) => {
                self.sealed_before(session_ref, session, border, &request, wanted, declared)
                    .await?
            }
            None => (Vec::new(), Some(wanted)),
        };
        // A window that starts at the border has only sealed messages before it.
        if let Some(border) = border.filter(|border| border.mid == base.through) {
            if window.entries.is_empty()
                && !sealed.iter().any(|entry| entry.ordinal == border.ordinal)
            {
                let newest = self
                    .closed_named(session_ref, &border, Named::Mid(&border.mid))
                    .await
                    .map_err(NotRead::Sealed)?;
                sealed.extend(newest.map(ClosedRow::provider_entry));
            }
            sealed.sort_by_key(|entry| entry.ordinal);
            sealed.dedup_by_key(|entry| entry.ordinal);
            sealed.extend(window.entries.iter().cloned());
            return Ok(ReadBefore {
                entries: sealed,
                messages: 0,
            });
        }
        // The index numbers the messages before the cut as the mapping does, once the
        // entries the runner wrote itself are left out and the messages a restart left
        // behind are counted in ([`Line`]), only if that gives the cut the ordinal the
        // window starts after.
        let lineage = session.lineage.clone();
        let through = base.through.clone();
        let cut = self
            .store
            .read(session_ref, |tx| tx.entry_ordinal(&lineage, &through))
            .map_err(|_| INDEX_UNREADABLE)?;
        let line = match cut {
            Some(cut) => Some(self.index_line(session_ref, session, cut).await?),
            None => None,
        };
        let Some(line) = line.filter(|line| line.mapped(line.cut) == Some(base.ordinal)) else {
            return Err("the runner's index doesn't number the cut as the window does".into());
        };
        let mut messages = 0;
        // When the read started waiting for a message's part numbers, if it did.
        let mut waits = Waits::default();
        let mut before = match wanted {
            None => Vec::new(),
            Some(Before::Mids(mids)) => {
                // A message the index holds nowhere before the cut isn't on the session's
                // history there (or is one the runner wrote itself, which the host's
                // history doesn't hold): the read leaves it out, as the whole transcript
                // would.
                let at = self.indexed(session_ref, session, &mids, &line, true)?;
                let read = self
                    .entries_at(session_ref, session, &at, window, &line, &mut messages)
                    .await?;
                self.numbered_from_rows(session_ref, session, read, &line, &mut waits, declared)
                    .await?
            }
            Some(Before::Tags(tags)) => {
                // A number of a stretch whose numbers can't be placed refuses the whole
                // read by name, whatever else it names.
                let lineage = session.lineage.clone();
                let stretches = self
                    .store
                    .read(session_ref, |tx| tx.numbers_unknown(&lineage))
                    .map_err(|_| NUMBERS_UNREADABLE)?;
                let covered = crate::runner::store::number_unknown::covered(&stretches, &tags);
                if !covered.is_empty() {
                    return Err(NotRead::NumbersUnknown {
                        tags: Some(covered),
                    });
                }
                let numbering = self.numbering(session_ref, session, base, &line)?;
                self.tagged_before(
                    session_ref,
                    session,
                    &tags,
                    window,
                    &line,
                    &numbering,
                    &mut waits,
                    &mut messages,
                )
                .await?
            }
            Some(Before::From(from)) => {
                self.range_before(
                    session_ref,
                    session,
                    &request,
                    from,
                    window,
                    &line,
                    &mut waits,
                    &mut messages,
                    declared,
                )
                .await?
            }
        };
        // A page names the session's newest entry. The window's newest is it; a window
        // holding nothing yet leaves the cut's entry the newest.
        if window.entries.is_empty() && !before.iter().any(|entry| entry.ordinal == base.ordinal) {
            let at = [(base.ordinal, base.through.clone())];
            let read = self
                .entries_at(session_ref, session, &at, window, &line, &mut messages)
                .await?;
            before.extend(
                self.numbered_from_rows(session_ref, session, read, &line, &mut waits, declared)
                    .await?,
            );
        }
        before.extend(sealed);
        before.sort_by_key(|entry| entry.ordinal);
        before.dedup_by_key(|entry| entry.ordinal);
        before.extend(window.entries.iter().cloned());
        Ok(ReadBefore {
            entries: before,
            messages,
        })
    }

    /// The sealed entries that a read before the window needs, and what is left for the index.
    /// `None` when the sealed entries fill the page.
    async fn sealed_before(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        border: &Border,
        request: &ReadRequest,
        wanted: Before,
        declared: bool,
    ) -> Result<(Vec<Entry>, Option<Before>), NotRead> {
        let named = async |named| {
            self.closed_named(session_ref, border, named)
                .await
                .map(|row| row.map(ClosedRow::provider_entry))
                .map_err(NotRead::Sealed)
        };
        let mut sealed = Vec::new();
        let rest = match wanted {
            Before::From(from) if from > border.ordinal => Some(Before::From(from)),
            Before::From(from) => {
                sealed = self
                    .closed_entries(session_ref, border, from, |read| {
                        page_ends_within(request, read)
                    })
                    .await
                    .map_err(NotRead::Sealed)?;
                (!page_ends_within(request, &sealed)).then_some(Before::From(border.ordinal + 1))
            }
            Before::Tags(tags) => {
                let (closed, open): (Vec<_>, Vec<_>) = tags
                    .into_iter()
                    .partition(|tag| *tag <= border.tag_checkpoint);
                let mut unknown = Vec::new();
                for tag in closed {
                    let found = self.closed_tag(session_ref, border, tag).await;
                    match found.map_err(NotRead::Sealed)? {
                        Numbered::Row(row) => sealed.push(row.provider_entry()),
                        Numbered::Unknown => unknown.push(tag),
                        Numbered::Nothing => {}
                    }
                }
                if !unknown.is_empty() {
                    return Err(NotRead::NumbersUnknown {
                        tags: Some(unknown),
                    });
                }
                Some(Before::Tags(open))
            }
            Before::Mids(mids) => {
                let elsewhere = self.unindexed(session_ref, session, &mids)?;
                for mid in &elsewhere {
                    sealed.extend(named(Named::Mid(mid)).await?);
                }
                Some(Before::Mids(
                    mids.into_iter()
                        .filter(|mid| !elsewhere.contains(mid))
                        .collect(),
                ))
            }
        };
        if !declared && sealed.iter().any(|entry| entry.numbers_unknown) {
            return Err(NotRead::NumbersUnknown { tags: None });
        }
        Ok((sealed, rest))
    }

    /// The session's line in the runner's index up to index ordinal `cut` ([`Line`]): the
    /// runner-written entries at or before it, and the messages a restart left behind
    /// before it that the host still lists as entries. Pass `u64::MAX` for the whole line.
    /// `Err` when the store or the host can't be read just now, or when a left-behind
    /// message the host holds was written well apart from the entries its id places it
    /// between ([`OUT_OF_PLACE`]).
    pub(in crate::runner) async fn index_line(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        cut: u64,
    ) -> Result<Line, Why> {
        self.index_line_with(session_ref, session, cut, None).await
    }

    /// The caller can supply the host's exported rows when the session is parked and
    /// has no live handle for the usual by-id reads.
    pub(in crate::runner) async fn index_line_with(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        cut: u64,
        from_export: Option<&ListRows<'_>>,
    ) -> Result<Line, Why> {
        let lineage = session.lineage.clone();
        // Only OpenCode 2's intake leaves a restart's leftovers out of the index while its
        // window numbers them: Pi indexes the replies it excludes, and Claude Code's
        // mapping reads its journal, not this record. What a stop left out isn't in the
        // window either ([`Runner::host_rows`]), so nothing is counted in for it.
        let candidates: Vec<String> = if session.harness == crate::runner::host::OPENCODE2 {
            session
                .excluded_message_ids
                .difference(&session.stopped_message_ids)
                .cloned()
                .collect()
        } else {
            Vec::new()
        };
        let (written, placed) = self
            .store
            .read(session_ref, |tx| {
                let written = tx.runner_written_through(&lineage, cut)?;
                if candidates.is_empty() {
                    return Ok((written, Vec::new()));
                }
                let mut placed = self
                    .left_places
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .place(
                        tx,
                        session_ref,
                        (&lineage, session.history_version),
                        &candidates,
                    )?;
                // One placed after the cut, or after every entry the index holds yet,
                // isn't on this line.
                placed.retain(|(at, _)| at.before <= cut);
                Ok((written, placed))
            })
            .map_err(|_| INDEX_UNREADABLE)?;
        let mids: Vec<String> = placed.iter().map(|(_, mid)| mid.clone()).collect();
        let rows = match from_export {
            Some(read) if !mids.is_empty() => read(&mids)?,
            _ => self.listed_by_host(session, &mids).await?,
        };
        let mut left = Vec::new();
        for (at, mid) in placed {
            // A message the host doesn't hold (an undo removed it, or the resume prompt was
            // never posted) or that is no entry (a compaction marker) isn't numbered.
            let Some(row) = rows.get(&mid) else {
                continue;
            };
            if crate::runner::store::entry_codec::opencode2::model_role(row).is_none() {
                continue;
            }
            // OpenCode's ids carry the millisecond they were made, so a message its id places
            // between two entries was written about when they were. Its neighbours written
            // well after it (the one before) or well before it (the one after) say the
            // index's order isn't the host's here, and the place is refused.
            if let Some(created) = row["time"]["created"].as_u64() {
                let previous_later = at
                    .previous_written_at
                    .is_some_and(|previous| previous > created.saturating_add(OUT_OF_PLACE_MS));
                let next_earlier = at
                    .next_written_at
                    .is_some_and(|next| next.saturating_add(OUT_OF_PLACE_MS) < created);
                if previous_later || next_earlier {
                    return Err(OUT_OF_PLACE);
                }
            }
            left.push(LeftBehind {
                before: at.before,
                mid,
            });
        }
        left.sort_by(|a, b| (a.before, &a.mid).cmp(&(b.before, &b.mid)));
        Ok(Line {
            cut,
            written,
            left,
            placement_probes: mids.len(),
        })
    }

    /// Messages `mids` of the session that the host holds, by id; one it doesn't hold is
    /// left out. `Err` when the host can't be asked.
    async fn listed_by_host(
        &self,
        session: &SessionRecord,
        mids: &[String],
    ) -> Result<HashMap<String, Value>, Why> {
        let mut rows = HashMap::new();
        if mids.is_empty() {
            return Ok(rows);
        }
        let host = self.host_for(session).map_err(|_| NO_HOST)?;
        let handle = session.host.as_ref().ok_or(HOST_NOT_RUNNING)?;
        for mid in mids {
            match host.message(&session.key, &handle.id, mid).await {
                Ok(Some(raw)) => {
                    let row = serde_json::from_str(raw.get())
                        .map_err(|_| "a message the host served isn't JSON")?;
                    rows.insert(mid.clone(), row);
                }
                Ok(None) => {}
                Err(_) => return Err(HOST_UNREADABLE),
            }
        }
        Ok(rows)
    }

    /// The session's border, if its closed messages are in sealed files.
    fn border(&self, session_ref: &str) -> Result<Option<Border>, Why> {
        let compaction = self
            .compaction()
            .ok_or("this module holds no compaction state")?;
        let views = compaction
            .sessions
            .views(session_ref)
            .map_err(|_| "the session's compaction state is unreadable")?;
        Ok(views.border.clone())
    }

    /// Those of `mids` the runner knows nothing about: neither in the index of the session's
    /// line nor among the messages a restart left behind.
    fn unindexed(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mids: &[String],
    ) -> Result<Vec<String>, Why> {
        self.store
            .read(session_ref, |tx| {
                let mut unindexed = Vec::new();
                for mid in mids {
                    if !session.excluded_message_ids.contains(mid)
                        && tx.entry_ordinal(&session.lineage, mid)?.is_none()
                    {
                        unindexed.push(mid.clone());
                    }
                }
                Ok(unindexed)
            })
            .map_err(|_| INDEX_UNREADABLE)
    }

    /// How the parts of the messages up to `base`'s cut are numbered ([`Numbering`]), with
    /// the move's cut at the ordinal `line` gives it. `Err` for a moved session whose
    /// move's cut the runner's index doesn't hold at or before the window's cut: a revert
    /// removed it, or a later view cut further back, and its numbering then isn't one
    /// this read derives.
    fn numbering(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        base: &WindowBase,
        line: &Line,
    ) -> Result<Numbering, Why> {
        let compaction = self
            .compaction()
            .ok_or("this module holds no compaction state")?;
        let moved = compaction
            .sessions
            .moved(session_ref)
            .map_err(|_| "the session's compaction state is unreadable")?;
        let moved = match moved {
            None => None,
            Some(moved) if moved.through == base.through => Some((base.ordinal, moved.checkpoint)),
            Some(moved) => {
                let lineage = session.lineage.clone();
                let through = moved.through.clone();
                let at = self
                    .store
                    .read(session_ref, |tx| tx.entry_ordinal(&lineage, &through))
                    .map_err(|_| INDEX_UNREADABLE)?
                    .and_then(|at| line.mapped(at))
                    .ok_or("a moved session's own cut isn't at or before the window's")?;
                Some((at, moved.checkpoint))
            }
        };
        let views = compaction
            .sessions
            .views(session_ref)
            .map_err(|_| "the session's compaction state is unreadable")?;
        Ok(Numbering {
            cut: base.ordinal,
            checkpoint: base.checkpoint,
            moved,
            cut_high: views
                .resumes_above(&base.through)
                .and(views.translated_seed.as_ref())
                .and_then(|seed| seed.numbers)
                .map(|(_, high)| high),
        })
    }

    /// The ordinal the whole-transcript read gives each of `mids`, each one at or before
    /// the window's cut on `line`, oldest first. A message the index doesn't hold there
    /// (one off the session's history, or an entry the runner wrote itself, which the
    /// whole-transcript read doesn't hold either) is left out with `leave_out`, and is an
    /// `Err` without.
    fn indexed(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mids: &[String],
        line: &Line,
        leave_out: bool,
    ) -> Result<Vec<(u64, String)>, Why> {
        let lineage = session.lineage.clone();
        let ordinals = self
            .store
            .read(session_ref, |tx| {
                mids.iter()
                    .map(|mid| line.ordinal_of(tx, &lineage, mid))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(|_| INDEX_UNREADABLE)?;
        let mut at = Vec::with_capacity(mids.len());
        for (mid, ordinal) in mids.iter().zip(ordinals) {
            match ordinal {
                Some(ordinal) => at.push((ordinal, mid.clone())),
                None if leave_out => {}
                None => {
                    return Err("the read names a message the index holds nowhere before the cut")
                }
            }
        }
        at.sort();
        Ok(at)
    }

    /// The entries carrying `tags`: recorded request numbers keep their existing path;
    /// numbers no request showed are found in the table. A session moved here from
    /// another host searches both sides of its move's cut, since the whole-transcript
    /// selector returns every matching entry, including two carrying the same number.
    #[allow(clippy::too_many_arguments)]
    async fn tagged_before(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        tags: &[u64],
        window: &Window<'_>,
        line: &Line,
        numbering: &Numbering,
        waits: &mut Waits,
        messages: &mut usize,
    ) -> Result<Vec<Entry>, NotRead> {
        let compaction = self
            .compaction()
            .ok_or("this module holds no compaction state")?;
        let mut mids = BTreeSet::new();
        let mut recorded_tags = Vec::new();
        let mut unrecorded = Vec::new();
        for &tag in tags {
            // The newest record of each number: what it names now.
            let recorded = compaction
                .sessions
                .numbered(session_ref, tag, u64::MAX)
                .map_err(|_| "the recorded part numbers are unreadable")?;
            match recorded {
                Some((mid, _)) if numbering.moved.is_none() => {
                    mids.insert(mid);
                    recorded_tags.push(tag);
                }
                // A record can name only one side of an overlap; neither side may be
                // omitted from a provider's read of the current transcript.
                _ => unrecorded.push(tag),
            }
        }
        let mids: Vec<String> = mids.into_iter().collect();
        let at = self.indexed(session_ref, session, &mids, line, false)?;
        let read = self
            .entries_at(session_ref, session, &at, window, line, messages)
            .await?;
        let entries = numbering.each(self.recorded(session_ref, read)?)?;
        let carried = |tag: u64| {
            entries
                .iter()
                .any(|entry| entry.parts.iter().any(|part| part.tag == Some(tag)))
        };
        if !recorded_tags.iter().all(|&tag| carried(tag)) {
            return Err("a number isn't on the message it was recorded for".into());
        }
        if unrecorded.is_empty() {
            return Ok(entries);
        }
        // Ordinals here are the index's, not the mapped transcript's. Part numbers
        // increase independently before and after a move's cut; the provider's
        // checkpoint bounds only the numbers after it. The first stretch starts at the
        // line's first entry: an ordinal below it has no row, and the search would wait for
        // a fill that never writes one.
        let first = self
            .store
            .read(session_ref, |tx| tx.window_first(&session.lineage))
            .map_err(|_| INDEX_UNREADABLE)?;
        let stretches = match numbering.moved {
            Some((cut, checkpoint)) => {
                let moved = line
                    .indexed(cut)
                    .ok_or("a moved session's own cut isn't a message the index holds")?;
                vec![(first, moved, 0), (moved + 1, line.cut, checkpoint)]
            }
            None => vec![(first, line.cut, 0)],
        };
        loop {
            let progress = self.number_fill.progress.notified();
            let lineage = session.lineage.clone();
            let (covered, at, expected, missing) = self
                .store
                .read(session_ref, |tx| {
                    use crate::runner::store::message_numbers::NumberLookup;
                    let unknown = tx.numbers_unknown(&lineage)?;
                    let covered = crate::runner::store::number_unknown::covered(&unknown, tags);
                    let mut at = BTreeSet::new();
                    let mut expected: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
                    let mut missing = false;
                    for &tag in &unrecorded {
                        for &(first, last, floor) in &stretches {
                            if first > last || tag <= floor {
                                continue;
                            }
                            match tx.message_holding_number(&lineage, first, last, tag)? {
                                NumberLookup::Found(ordinal, mid) => {
                                    if let Some(ordinal) = line.mapped(ordinal) {
                                        expected.entry(mid.clone()).or_default().insert(tag);
                                        at.insert((ordinal, mid));
                                    }
                                }
                                NumberLookup::Absent => {}
                                NumberLookup::Filling => missing = true,
                            }
                        }
                    }
                    Ok((
                        covered,
                        at.into_iter().collect::<Vec<_>>(),
                        expected,
                        missing,
                    ))
                })
                .map_err(|_| NUMBERS_UNREADABLE)?;
            if !covered.is_empty() {
                return Err(NotRead::NumbersUnknown {
                    tags: Some(covered),
                });
            }
            if missing {
                self.wait_for_numbers(session_ref, waits, progress).await?;
                continue;
            }
            let read = self
                .entries_at(session_ref, session, &at, window, line, messages)
                .await?;
            let numbered = match self
                .numbered_from_rows(session_ref, session, read, line, waits, false)
                .await
            {
                Ok(numbered) => numbered,
                // The fill may have fixed an unknown stretch while this read mapped
                // its messages. Look up the tags again so its refusal names them.
                Err(NotRead::NumbersUnknown { .. }) => continue,
                Err(why) => return Err(why),
            };
            // A stale span can refill to different numbers. Every tag found on a row
            // must still be on that message, not just one of several tags: a shortened
            // span can move the others to another message which must be looked up too.
            if numbered.iter().any(|entry| {
                expected[&entry.mid]
                    .iter()
                    .any(|tag| !entry.parts.iter().any(|part| part.tag == Some(*tag)))
            }) {
                continue;
            }
            let mut all = entries;
            all.extend(numbered);
            return Ok(all);
        }
    }

    /// The entries from ordinal `from` on, before the window, read a page at a time until
    /// the `after` read `request` fills its page inside them, or the cut is reached. A
    /// read from the cut's own entry on reads that one message. Each entry is numbered on
    /// its own, from its row in the runner's numbers table ([`Self::numbered_from_rows`]).
    /// Ordinals are the whole-transcript read's; each is looked up in the index at the
    /// ordinal `line` gives it there, so the entries the runner wrote itself are passed
    /// over.
    #[allow(clippy::too_many_arguments)]
    async fn range_before(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        request: &ReadRequest,
        from: u64,
        window: &Window<'_>,
        line: &Line,
        waits: &mut Waits,
        messages: &mut usize,
        declared: bool,
    ) -> Result<Vec<Entry>, NotRead> {
        let base = window.base;
        let limit = match &request.select {
            Select::After { limit, .. } => *limit,
            _ => None,
        };
        let page = limit.map_or(PAGE, |limit| limit.saturating_add(1).clamp(1, PAGE));
        let lineage = session.lineage.clone();
        let mut numbered: Vec<Entry> = Vec::new();
        let mut next = from;
        loop {
            let last = next.saturating_add(page - 1).min(base.ordinal);
            let mids = self
                .store
                .read(session_ref, |tx| {
                    (next..=last)
                        .map(|ordinal| line.mid_at(tx, &lineage, ordinal))
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
                .map_err(|_| INDEX_UNREADABLE)?;
            let at = (next..=last)
                .zip(mids)
                .map(|(ordinal, mid)| mid.map(|mid| (ordinal, mid)))
                .collect::<Option<Vec<_>>>()
                .ok_or("the runner's index misses an entry before the cut")?;
            let read = self
                .entries_at(session_ref, session, &at, window, line, messages)
                .await?;
            numbered.extend(
                self.numbered_from_rows(session_ref, session, read, line, waits, declared)
                    .await?,
            );
            if last == base.ordinal || page_ends_within(request, &numbered) {
                return Ok(numbered);
            }
            next = last + 1;
        }
    }

    /// The entries of the messages `at`, each the ordinal the whole-transcript read gives
    /// it and its message id, all before `window`, oldest first: read from the host, with
    /// what each one's mapping reads beside it, and mapped as the whole-transcript read
    /// maps them. Their parts aren't numbered yet. A message after one of them is found in
    /// the index at the ordinal `line` gives it there.
    async fn entries_at(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        at: &[(u64, String)],
        window: &Window<'_>,
        line: &Line,
        messages: &mut usize,
    ) -> Result<Vec<Entry>, Why> {
        self.entries_at_checked(session_ref, session, at, window, line, messages, false)
            .await
            .map(|(entries, _)| entries)
    }

    /// Message `mid` as a model request carries it, each of its calls with its result, and
    /// the rows it was read from, oldest first. Only those rows are asked of the host. `None`
    /// for a message that the session doesn't hold any more, or that can't be read as an
    /// entry. A refusal says that the host or the store can't be read just now.
    pub(in crate::runner) async fn entry_with_results(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mid: &str,
    ) -> Result<Option<(Entry, Vec<Value>)>, crate::runner::Refusal> {
        match self.read_with_results(session_ref, session, mid).await {
            Ok(found) => Ok(found),
            Err(why) if passing(why) => Err(crate::runner::Refusal::transient(why)),
            Err(why) => {
                tracing::warn!(target: "compaction", session = session_ref, mid, reason = why,
                    "a message can't be read with its calls' results");
                Ok(None)
            }
        }
    }

    async fn read_with_results(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mid: &str,
    ) -> Result<Option<(Entry, Vec<Value>)>, Why> {
        let line = self.index_line(session_ref, session, u64::MAX).await?;
        let lineage = &session.lineage;
        let place = self
            .store
            .read(session_ref, |tx| {
                let Some(ordinal) = line.ordinal_of(tx, lineage, mid)? else {
                    return Ok(None);
                };
                let last = tx.entry_catalog(lineage)?.end.saturating_sub(1);
                Ok(Some((ordinal, line.closed_end(last))))
            })
            .map_err(|_| INDEX_UNREADABLE)?;
        let Some((ordinal, newest)) = place else {
            return Ok(None);
        };
        // No window was read, so every later message this one needs is looked up by its id.
        let base = WindowBase {
            through: String::new(),
            ordinal: newest,
            checkpoint: 0,
        };
        let window = Window {
            rows: &[],
            entries: &[],
            base: &base,
        };
        let at = [(ordinal, mid.to_owned())];
        let (mut entries, rows) = self
            .entries_at_checked(session_ref, session, &at, &window, &line, &mut 0, false)
            .await?;
        Ok(entries.pop().map(|entry| (entry, rows)))
    }

    /// [`Self::entries_at`], with every row that was read for it, oldest first.
    pub(in crate::runner) async fn own_list_entries(
        &self,
        reference: &str,
        session: &SessionRecord,
        at: &[(u64, String)],
        newest: u64,
    ) -> Result<(Vec<Entry>, Vec<Value>), Why> {
        // A listed chat has no runner-written messages or interrupted runner requests.
        let line = Line {
            cut: newest,
            written: Vec::new(),
            left: Vec::new(),
            placement_probes: 0,
        };
        let base = WindowBase {
            through: String::new(),
            ordinal: newest,
            checkpoint: 0,
        };
        let window = Window {
            rows: &[],
            entries: &[],
            base: &base,
        };
        self.entries_at_checked(reference, session, at, &window, &line, &mut 0, true)
            .await
    }

    /// [`Self::entries_at`], with every row that was read for it, oldest first.
    #[allow(clippy::too_many_arguments)]
    async fn entries_at_checked(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        at: &[(u64, String)],
        window: &Window<'_>,
        line: &Line,
        messages: &mut usize,
        verify: bool,
    ) -> Result<(Vec<Entry>, Vec<Value>), Why> {
        let mids: Vec<String> = at.iter().map(|(_, mid)| mid.clone()).collect();
        let mut rows = self.host_messages(session_ref, session, &mids).await?;
        *messages += mids.len();
        let mut order: BTreeMap<u64, String> = at.iter().cloned().collect();
        // A tool call whose result the host stores in a later message takes its result
        // from there ([`unanswered`]). Pi's results of one model step follow it, one
        // message each, so a step with `n` calls unanswered among the messages read finds
        // them in the `n` messages after it, unless a message Pi treats as closing the
        // step without them comes first (`crate::neutral::pi::results_in_runs`), which
        // those messages show too; Claude Code's are all in the one message after it.
        // Those past the cut are the window's own, already read. Beyond the newest
        // entry, results may not have been written yet.
        let waiting = unanswered(&session.harness, at, &order, &rows);
        if !waiting.is_empty() {
            let newest = window
                .entries
                .last()
                .map_or(window.base.ordinal, |e| e.ordinal);
            let wanted: BTreeSet<u64> = waiting
                .into_iter()
                .flatten()
                .filter(|ordinal| *ordinal <= newest && !order.contains_key(ordinal))
                .collect();
            let (inside, outside): (Vec<u64>, Vec<u64>) = wanted
                .into_iter()
                .partition(|ordinal| *ordinal > window.base.ordinal);
            for ordinal in inside {
                let (mid, row) = window
                    .message_at(ordinal)
                    .ok_or("the window misses the messages after a tool call")?;
                rows.insert(mid.clone(), row);
                order.insert(ordinal, mid);
            }
            let lineage = session.lineage.clone();
            let later = self
                .store
                .read(session_ref, |tx| {
                    outside
                        .iter()
                        .map(|&ordinal| line.mid_at(tx, &lineage, ordinal))
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
                .map_err(|_| INDEX_UNREADABLE)?;
            let later = outside
                .into_iter()
                .zip(later)
                .map(|(ordinal, mid)| mid.map(|mid| (ordinal, mid)))
                .collect::<Option<Vec<_>>>()
                .ok_or("the index misses the messages after a tool call")?;
            let mids: Vec<String> = later.iter().map(|(_, mid)| mid.clone()).collect();
            rows.extend(self.host_messages(session_ref, session, &mids).await?);
            *messages += mids.len();
            order.extend(later);
            if unanswered(&session.harness, at, &order, &rows)
                .iter()
                .any(|ordinals| *ordinals.start() <= newest)
            {
                return Err("a tool call's result isn't in the messages after it");
            }
        }
        if verify {
            self.verify_view_rows(session_ref, session, &rows)?;
        }
        if session.harness == crate::runner::host::ANTIGRAVITY {
            self.store
                .read(session_ref, |tx| tx.show_step_pictures(rows.values_mut()))
                .map_err(|_| INDEX_UNREADABLE)?;
        }
        // Every message read, oldest first: what the runner's facts are read for, and
        // where results are taken from.
        let read: Vec<Value> = order.values().map(|mid| rows[mid].clone()).collect();
        let known = self
            .compaction_known(session_ref, session, &read)
            .await
            .map_err(|_| FACTS_UNREADABLE)?;
        let results = Results::of(&session.harness, &order, &read);
        let mut entries = Vec::with_capacity(at.len());
        for (ordinal, mid) in at {
            let entry = map_one(&session.harness, &rows[mid], *ordinal, &known, &results)?
                .ok_or("the index holds a message that is no entry")?;
            entries.push(entry);
        }
        drop(results);
        Ok((entries, read))
    }

    fn verify_view_rows(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        rows: &HashMap<String, Value>,
    ) -> Result<(), Why> {
        let indexed = self
            .store
            .read(session_ref, |tx| {
                tx.entry_indexes_by_mid(
                    &session.lineage,
                    &rows.keys().map(String::as_str).collect::<Vec<_>>(),
                )
            })
            .map_err(|_| INDEX_UNREADABLE)?;
        if indexed.len() != rows.len() {
            return Err("the read names a message the index holds nowhere before the cut");
        }
        let profile = crate::compaction::serializer_profile(&session.harness)
            .ok_or("the session's harness has no serializer")?;
        for entry in indexed {
            let row = &rows[&entry.mid];
            let body = if session.harness == crate::runner::host::CLAUDE_CODE {
                &row["message"]
            } else {
                row
            };
            if crate::runner::store::harness_content::served_if_unchanged(
                profile,
                session.replies().at(entry.ordinal),
                body,
                &entry.entry_digest,
            )
            .map_err(|_| "a message the host served can't be checked")?
            .is_none()
            {
                return Err("a message the index names changed in the host");
            }
        }
        Ok(())
    }

    /// Reopen a window at a cut before the stored one: a view's earlier cut, a view's cut
    /// when no window holds the numbers that prove it, or the message reads start after
    /// once the view's window is gone ([`crate::neutral::views::Views::anchor`]). Resolve
    /// the cut's id through the index, verify its host body's digest and number its parts
    /// from the stored row, as a provider's message-id read does. Only the suffix after the
    /// cut is listed. `None` when the host no longer holds the cut on the session's path.
    pub(super) async fn earlier_view_window(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        through: &str,
    ) -> Result<Option<(Vec<super::Row>, Vec<Entry>, WindowBase)>, NotRead> {
        let border = self
            .border_window(session_ref, through)
            .map_err(|_| "the session's compaction state is unreadable")?;
        if let Some(base) = border {
            let rows = self
                .host_rows(session_ref, session, None)
                .await
                .map_err(|_| HOST_UNREADABLE)?
                .unwrap_or_default();
            let entries = self
                .map_rows(session_ref, session, &rows, None)
                .await
                .map_err(|_| HOST_UNREADABLE)?;
            return Ok(Some((rows, entries, base)));
        }
        let cut = self
            .store
            .read(session_ref, |tx| {
                tx.entry_ordinal(&session.lineage, through)
            })
            .map_err(|_| INDEX_UNREADABLE)?
            .ok_or("the read names a message the index holds nowhere before the cut")?;
        let line = self.index_line(session_ref, session, cut).await?;
        let ordinal = line
            .mapped(cut)
            .ok_or("the view's cut is not a host entry")?;
        let Some(rows) = self
            .host_rows(session_ref, session, Some(through))
            .await
            .map_err(|_| HOST_UNREADABLE)?
        else {
            return Ok(None);
        };
        let mut base = WindowBase {
            through: through.to_owned(),
            ordinal,
            checkpoint: 0,
        };
        let entries = self
            .map_rows(session_ref, session, &rows, Some(&base))
            .await
            .map_err(|_| HOST_UNREADABLE)?;
        let window = Window {
            rows: &rows,
            entries: &entries,
            base: &base,
        };
        let (read, _) = self
            .entries_at_checked(
                session_ref,
                session,
                &[(ordinal, through.to_owned())],
                &window,
                &line,
                &mut 0,
                true,
            )
            .await?;
        let mut waits = Waits::default();
        self.numbered_from_rows(session_ref, session, read, &line, &mut waits, false)
            .await?;
        loop {
            let progress = self.number_fill.progress.notified();
            if let Some(checkpoint) = self
                .store
                .read(session_ref, |tx| tx.numbers_through(cut, Some(through)))
                .map_err(|_| NUMBERS_UNREADABLE)?
            {
                base.checkpoint = checkpoint;
                break;
            }
            self.wait_for_numbers(session_ref, &mut waits, progress)
                .await?;
        }
        let entries = self
            .map_rows(session_ref, session, &rows, Some(&base))
            .await
            .map_err(|_| HOST_UNREADABLE)?;
        Ok(Some((rows, entries, base)))
    }

    /// Each of `entries` with the numbers requests recorded for it, if any did.
    fn recorded(
        &self,
        session_ref: &str,
        entries: Vec<Entry>,
    ) -> Result<Vec<(Entry, Recorded)>, Why> {
        let compaction = self
            .compaction()
            .ok_or("this module holds no compaction state")?;
        entries
            .into_iter()
            .map(|entry| {
                let recorded = compaction
                    .sessions
                    .shown_numbers(session_ref, &entry.mid)
                    .map_err(|_| "the recorded part numbers are unreadable")?
                    .filter(|(low, _)| *low > 0);
                Ok((entry, recorded))
            })
            .collect()
    }

    /// `entries`, mapped from messages before the window and not numbered yet, each
    /// numbered from its row in the runner's numbers table: its parts take the numbers
    /// from the row's lowest on, and must take exactly the row's span. A message without
    /// a row makes the read wait for the fill of the session's old part numbers, which it
    /// asks to serve this session first ([`Self::wait_for_numbers`]); so does a row the
    /// fill wrote below the window whose count it hasn't checked yet, since a count that
    /// misses its check makes that whole history one whose numbers can't be placed. A row
    /// that doesn't fit its message is deleted with every row below it, and filled again,
    /// and the read waits for it the same way. Each entry is found in the table at the
    /// ordinal `line` gives it in the index.
    ///
    /// A message in a stretch whose numbers can't be placed
    /// ([`crate::runner::store::number_unknown`]) is served without numbers and marked
    /// ([`marked`]) when the session's provider `declared` it takes such entries; otherwise
    /// the read is refused.
    async fn numbered_from_rows(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        entries: Vec<Entry>,
        line: &Line,
        waits: &mut Waits,
        declared: bool,
    ) -> Result<Vec<Entry>, NotRead> {
        let indexed: Vec<Option<u64>> = entries
            .iter()
            .map(|entry| line.indexed(entry.ordinal))
            .collect();
        loop {
            // Asked for before the rows are read, so a step of the fill that ends between
            // the read and the wait still wakes it.
            let progress = self.number_fill.progress.notified();
            let lineage = session.lineage.clone();
            let (state, rows, stretches) = self
                .store
                .read(session_ref, |tx| {
                    let state = tx
                        .number_fill_state()?
                        .filter(|state| state.lineage == lineage);
                    let rows = indexed
                        .iter()
                        .map(|ordinal| {
                            ordinal
                                .map(|ordinal| tx.message_number_row(ordinal))
                                .transpose()
                        })
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    let stretches = tx.numbers_unknown(&lineage)?;
                    Ok((state, rows, stretches))
                })
                .map_err(|_| NUMBERS_UNREADABLE)?;
            // The rows at or above the one the walk down started from were written from
            // numbers mapping gave (intake, the window); the walk's own rows below it are
            // served once its count passed its check.
            let checked = |ordinal: u64| {
                state.as_ref().is_none_or(|state| {
                    state.checked
                        || state.filled
                        || state.start.is_none_or(|start| ordinal >= start)
                })
            };
            let mut numbered = Vec::with_capacity(entries.len());
            let mut missing = false;
            for ((entry, row), &ordinal) in entries.iter().zip(rows).zip(&indexed) {
                // A message a restart left behind has no row: the host leaves it out of
                // every request, so none of its parts takes a number.
                let Some(ordinal) = ordinal else {
                    numbered.push(left_behind_numbered(entry.clone())?);
                    continue;
                };
                if stretches.iter().any(|stretch| stretch.holds(ordinal)) {
                    if !declared {
                        return Err(NotRead::NumbersUnknown { tags: None });
                    }
                    numbered.push(marked(entry.clone()));
                    continue;
                }
                let numbers = match row.flatten() {
                    Some((mid, numbers)) if mid == entry.mid && checked(ordinal) => numbers,
                    _ => {
                        missing = true;
                        break;
                    }
                };
                match numbered_by_row(entry.clone(), numbers) {
                    Some(entry) => numbered.push(entry),
                    None => {
                        self.refill_numbers(session_ref, entry, numbers, ordinal);
                        missing = true;
                        break;
                    }
                }
            }
            if !missing {
                return Ok(numbered);
            }
            self.wait_for_numbers(session_ref, waits, progress).await?;
        }
    }

    /// A read found the row of `entry`, at index ordinal `ordinal`, holding `numbers`,
    /// which don't fit the entry's parts: delete that row and every row below it, log and
    /// count it, and fill them again. A wrong number is never served.
    fn refill_numbers(
        &self,
        session_ref: &str,
        entry: &Entry,
        numbers: crate::runner::store::message_numbers::Numbers,
        ordinal: u64,
    ) {
        let parts = crate::neutral::numbered_parts(entry);
        match self
            .store
            .write(session_ref, |tx| tx.refill_numbers_through(ordinal))
        {
            Ok(deleted) => {
                self.number_fill.count_refilled();
                tracing::warn!(target: "compaction", session = session_ref, mid = %entry.mid,
                    ordinal, parts, row_low = numbers.map(|(low, _)| low),
                    row_high = numbers.map(|(_, high)| high), deleted,
                    "a message's part-number row doesn't fit its parts; the rows from it down are filled again");
            }
            Err(error) => {
                tracing::warn!(target: "compaction", session = session_ref, mid = %entry.mid,
                    %error, "a message's part-number row doesn't fit its parts, and the rows weren't deleted");
            }
        }
        self.queue_number_fill(session_ref, super::number_fill::Priority::Waited);
    }

    /// Wait for the fill of `session_ref`'s old part numbers to take a step, having asked
    /// it to serve this session first and without its pause: until `progress` (taken
    /// before the caller found a row missing) fires, or the read's wait, which starts at
    /// its first call here, has lasted [`super::number_fill::NUMBERS_WAIT`]. Past that
    /// the read is refused as one to ask again ([`NotRead::Filling`]). No lock or store
    /// write is held meanwhile.
    async fn wait_for_numbers(
        &self,
        session_ref: &str,
        waits: &mut Waits,
        progress: tokio::sync::futures::Notified<'_>,
    ) -> Result<(), NotRead> {
        let now = tokio::time::Instant::now();
        let deadline = *waits
            .deadline
            .get_or_insert_with(|| now + self.number_fill.wait_bound());
        if now >= deadline {
            return Err(NotRead::Filling);
        }
        // A fill that stopped without giving the row (one that can't count down from the
        // window yet) is asked again, but not in a tight loop.
        if waits.asked && !self.number_fill.busy(session_ref) {
            tokio::time::sleep_until(deadline.min(now + RECHECK)).await;
        }
        waits.asked = true;
        self.queue_number_fill(session_ref, super::number_fill::Priority::Waited);
        match tokio::time::timeout_at(deadline, progress).await {
            Ok(()) => Ok(()),
            Err(_) => Err(NotRead::Filling),
        }
    }

    /// Messages `mids` of the session, by id, each as [`Self::host_rows`] gives it: from
    /// the host one by one, or from the harness's store for a host that doesn't serve a
    /// message (Pi, whose extension hands messages over as they finish). `Err` when one
    /// can't be read, or isn't there.
    pub(in crate::runner) async fn host_messages(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mids: &[String],
    ) -> Result<HashMap<String, Value>, Why> {
        self.read_host_messages(session_ref, session, mids, Lacking::Refuses)
            .await
    }

    /// The messages among `mids` that the host holds. `Err` when the host can't say, which can
    /// pass: it has just started, or doesn't answer.
    pub(in crate::runner) async fn held_host_messages(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mids: &[String],
    ) -> Result<HashMap<String, Value>, Why> {
        self.read_host_messages(session_ref, session, mids, Lacking::LeftOut)
            .await
    }

    /// Media locators that can no longer be resolved are omitted rather than
    /// making every other item in the held request unreadable.
    pub(in crate::runner) async fn host_messages_if_present(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mids: &[String],
    ) -> HashMap<String, Value> {
        self.read_host_messages(session_ref, session, mids, Lacking::LeftOutUnread)
            .await
            .unwrap_or_default()
    }

    /// The messages `mids` as Claude Code's session file has them. One that isn't there is left
    /// out.
    pub(in crate::runner) async fn session_file_rows(
        &self,
        session_ref: &str,
        mids: Vec<String>,
    ) -> Result<HashMap<String, Value>, String> {
        let reader = self
            .store
            .read(session_ref, |tx| tx.content_reader())
            .map_err(|error| error.to_string())?;
        tokio::task::spawn_blocking(move || {
            let mids: Vec<&str> = mids.iter().map(String::as_str).collect();
            reader.transcript_rows(&mids, crate::runner::store::entries::MAX_ENTRY_BYTES)
        })
        .await
        .map_err(|error| error.to_string())?
    }

    async fn read_host_messages(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mids: &[String],
        lacking: Lacking,
    ) -> Result<HashMap<String, Value>, Why> {
        if mids.is_empty() {
            return Ok(HashMap::new());
        }
        let host = self.host_for(session).map_err(|_| NO_HOST);
        let handle = session.host.as_ref().ok_or(HOST_NOT_RUNNING);
        let _span = span("host_messages");
        // Claude Code serves a message as the body a model request carried it in, not as
        // the row its compaction maps: those rows come from the session file's journal,
        // read for these messages alone.
        if session.harness == crate::runner::host::CLAUDE_CODE {
            let wanted: Vec<&str> = mids.iter().map(String::as_str).collect();
            let answer = match (&host, &handle) {
                (Ok(host), Ok(handle)) => {
                    host.transcript_rows(&session.key, &handle.id, &wanted)
                        .await
                }
                _ => Err(thalamus_harness::read_surface::ReadError::SessionGone),
            };
            let rows = match answer {
                // The host answers only for a chat whose program runs, and an idle chat's
                // doesn't. Then every row that the index names is written in the session file.
                // While a turn runs, only the host knows that of the newest reply.
                Err(thalamus_harness::read_surface::ReadError::SessionGone) => self
                    .session_file_rows(session_ref, mids.to_vec())
                    .await
                    .map_err(|_| HOST_UNREADABLE)?,
                answer => answer.map_err(|_| HOST_UNREADABLE)?,
            };
            if lacking == Lacking::Refuses && !mids.iter().all(|mid| rows.contains_key(mid)) {
                return Err("the host doesn't hold a message the index names");
            }
            return Ok(rows);
        }
        let mut rows = if session.harness == crate::runner::host::OPENCODE2 {
            self.messages_on_disk(session_ref, session, mids).await
        } else {
            HashMap::new()
        };
        let mids: Vec<&String> = mids.iter().filter(|mid| !rows.contains_key(*mid)).collect();
        if mids.is_empty() {
            return Ok(rows);
        }
        let (host, handle) = (host?, handle?);
        // A few reads at a time, each read in full before the next few start.
        let mut pending = mids
            .iter()
            .map(|mid| host.message(&session.key, &handle.id, mid))
            .collect::<Vec<_>>()
            .into_iter();
        let mut found = Vec::with_capacity(mids.len());
        loop {
            let batch: Vec<_> = pending.by_ref().take(READS_AT_ONCE).collect();
            if batch.is_empty() {
                break;
            }
            found.extend(futures_util::future::join_all(batch).await);
        }
        for (mid, found) in mids.iter().copied().zip(found) {
            match found {
                Ok(Some(raw)) => {
                    let row = match serde_json::from_str(raw.get()) {
                        Ok(row) => row,
                        Err(_) if lacking == Lacking::LeftOutUnread => continue,
                        Err(_) => return Err("a message the host served isn't JSON"),
                    };
                    rows.insert(mid.clone(), row);
                }
                Ok(None) if lacking != Lacking::Refuses => continue,
                Ok(None) => return Err("the host doesn't hold a message the index names"),
                Err(thalamus_harness::read_surface::ReadError::Unsupported) => {
                    let mids: Vec<String> = mids.iter().copied().cloned().collect();
                    return self.stored_messages(session_ref, &mids, lacking).await;
                }
                Err(_) if lacking == Lacking::LeftOutUnread => continue,
                Err(_) => return Err(HOST_UNREADABLE),
            }
        }
        Ok(rows)
    }

    /// Those of `mids` that the harness's own files hold as they were taken in
    /// ([`HarnessContent::on_disk`]). The others have to come from its host.
    ///
    /// [`HarnessContent::on_disk`]: crate::runner::store::harness_content::HarnessContent::on_disk
    async fn messages_on_disk(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mids: &[String],
    ) -> HashMap<String, Value> {
        let wanted: Vec<&str> = mids.iter().map(String::as_str).collect();
        let indexed = self.store.read(session_ref, |tx| {
            let entries = tx.entry_indexes_by_mid(&session.lineage, &wanted)?;
            Ok((tx.content_reader()?, entries))
        });
        let Ok((reader, entries)) = indexed else {
            return HashMap::new();
        };
        let replies = session.replies();
        let read = tokio::task::spawn_blocking(move || {
            crate::runner::store::entries::unchanged_on_disk(&*reader, replies, &entries)
        });
        read.await.unwrap_or_default()
    }

    /// [`Self::host_messages`] from the harness's store, where the session's locator
    /// says its messages are.
    async fn stored_messages(
        &self,
        session_ref: &str,
        mids: &[String],
        lacking: Lacking,
    ) -> Result<HashMap<String, Value>, Why> {
        let reader = self
            .store
            .read(session_ref, |tx| tx.content_reader())
            .map_err(|_| HARNESS_STORE_UNREADABLE)?;
        let wanted = mids.to_vec();
        let found = tokio::task::spawn_blocking(move || {
            let mids: Vec<&str> = wanted.iter().map(String::as_str).collect();
            reader.messages(&mids)
        })
        .await
        .map_err(|_| HARNESS_STORE_STOPPED)?
        .map_err(|_| HARNESS_STORE_UNREADABLE)?;
        if lacking == Lacking::Refuses && !mids.iter().all(|mid| found.contains_key(mid)) {
            return Err("the harness's store doesn't hold a message the index names");
        }
        Ok(found)
    }
}

/// The expected ordinals of tool result messages still missing from `rows` (ordered by
/// `order`) for the calls in `at`. Pi's results occupy one message per call, starting
/// right after the assistant. Each result found in the contiguous run after a call takes
/// up one of those slots. Claude Code puts all results in the single following message,
/// so that message must answer every call if it already exists.
pub(in crate::runner) fn unanswered(
    harness: &str,
    at: &[(u64, String)],
    order: &BTreeMap<u64, String>,
    rows: &HashMap<String, Value>,
) -> Vec<RangeInclusive<u64>> {
    use crate::runner::host::{ANTIGRAVITY, CLAUDE_CODE, PI};
    if !matches!(harness, PI | CLAUDE_CODE | ANTIGRAVITY) {
        return Vec::new();
    }
    let read: Vec<Value> = order.values().map(|mid| rows[mid].clone()).collect();
    let results = Results::of(harness, order, &read);
    at.iter()
        .filter_map(|(ordinal, mid)| {
            let known = crate::neutral::Known::default();
            let entry = map_one(harness, &rows[mid], *ordinal, &known, &results)
                .ok()
                .flatten()?;
            let (answered, missing) = crate::neutral::session::mapped::tool_parts(Some(&entry))
                .fold((0, 0), |(answered, missing), (id, call)| {
                    if results.answers(mid, id, call) {
                        (answered + 1, missing)
                    } else {
                        (answered, missing + 1)
                    }
                });
            match (harness, missing) {
                (_, 0) => None,
                // A named read can include the last result but omit the first.
                // Look up only absent rows in the bounded set of result slots.
                (ANTIGRAVITY, _) => Some(ordinal + 1..=ordinal + answered + missing),
                (PI, _) => Some(ordinal + answered + 1..=ordinal + answered + missing),
                _ => Some(ordinal + 1..=ordinal + 1),
            }
        })
        .collect()
}

/// The tool results among the messages read, by the call each answers, as the harness's
/// whole-transcript mapping takes them from beside a call's message.
pub(in crate::runner) enum Results<'a> {
    /// Pi's, by assistant message and call id.
    Pi(crate::neutral::pi::Results<'a>),
    /// Claude Code's, by the call's key ([`crate::neutral::claude_code::call_key`]).
    ClaudeCode(HashMap<String, &'a Value>),
    /// The agent stores each function response as a separate step.
    Antigravity(HashMap<(&'a str, &'a str), &'a Value>),
    /// None: the harness keeps a call's result in the call's own message.
    Within,
}

impl<'a> Results<'a> {
    /// The results among `read`, the messages read, oldest first, each at the ordinal
    /// `order` gives it. Pi's are taken from each run of messages that follow one another
    /// with nothing left out between them: whether a call Pi closed without a result is
    /// closed shows only in the messages right after its own.
    pub(in crate::runner) fn of(
        harness: &str,
        order: &BTreeMap<u64, String>,
        read: &'a [Value],
    ) -> Self {
        match harness {
            "pi" => {
                let ordinals: Vec<u64> = order.keys().copied().collect();
                let mut runs = Vec::new();
                let mut start = 0;
                for end in 1..=read.len() {
                    if end == read.len() || ordinals[end] != ordinals[end - 1] + 1 {
                        runs.push(&read[start..end]);
                        start = end;
                    }
                }
                Self::Pi(crate::neutral::pi::results_in_runs(runs))
            }
            crate::runner::host::CLAUDE_CODE => {
                Self::ClaudeCode(crate::neutral::claude_code::results(read))
            }
            crate::runner::host::ANTIGRAVITY => {
                Self::Antigravity(crate::neutral::antigravity::results(read))
            }
            _ => Self::Within,
        }
    }

    /// Whether the result of the call a tool part of message `mid` makes is among them:
    /// `id` is the part's id and `call` its call's id.
    fn answers(&self, mid: &str, id: &str, call: &str) -> bool {
        match self {
            Self::Pi(results) => results.contains_key(&(mid, id)),
            Self::ClaudeCode(results) => {
                results.contains_key(&crate::neutral::claude_code::call_key(mid, call))
            }
            Self::Antigravity(results) => results.contains_key(&(mid, call)),
            Self::Within => true,
        }
    }

    /// The original result behind a `session.entries` tool part. Its native blocks
    /// also tell the archive where the result occurred and hold any file bytes.
    pub(in crate::runner) fn block(&self, mid: &str, call: &str) -> Option<&'a Value> {
        match self {
            Self::Pi(results) => results.get(&(mid, call)).copied(),
            Self::ClaudeCode(results) => results
                .get(&crate::neutral::claude_code::call_key(mid, call))
                .copied(),
            Self::Antigravity(results) => results.get(&(mid, call)).copied(),
            Self::Within => None,
        }
    }
}

/// `row` as the entry that takes ordinal `ordinal`, mapped by its harness's mapping with
/// the runner's facts `known` and `results`, the results among the messages read. `None`
/// for a row that is no entry.
pub(in crate::runner) fn map_one(
    harness: &str,
    row: &Value,
    ordinal: u64,
    known: &crate::neutral::Known,
    results: &Results<'_>,
) -> Result<Option<Entry>, Why> {
    let mapped = match (harness, results) {
        (crate::runner::host::OPENCODE2, _) => {
            crate::neutral::opencode2::entry(0, row, ordinal, known)
        }
        ("pi", Results::Pi(results)) => crate::neutral::pi::entry(0, row, ordinal, known, results),
        (crate::runner::host::CLAUDE_CODE, Results::ClaudeCode(results)) => {
            crate::neutral::claude_code::entry(0, row, ordinal, known, results)
        }
        (crate::runner::host::ANTIGRAVITY, Results::Antigravity(results)) => {
            let mid = row["id"].as_str().ok_or("the stored step has no id")?;
            crate::neutral::antigravity::entry(
                row,
                mid,
                row["createdAt"].as_u64().unwrap_or_default(),
                ordinal,
                known,
                results,
            )
            .map(Some)
        }
        _ => return Err("no entry mapping for the session's harness"),
    };
    mapped.map_err(|_| "a message before the window can't be read as an entry")
}

#[cfg(test)]
mod line_tests {
    use super::{LeftBehind, Line};

    #[test]
    fn antigravity_before_window_joins_parallel_results_across_a_page_boundary() {
        use super::{map_one, unanswered, Results};
        use crate::runner::host::ANTIGRAVITY;
        use serde_json::json;
        let rows = [
            json!({"role":"model","id":"step-4","createdAt":17,"parts":[
                {"functionCall":{"id":"a","name":"echo","args":{}}},
                {"functionCall":{"id":"b","name":"echo","args":{}}}]}),
            json!({"role":"user","id":"step-5","parts":[{"functionResponse":{"id":"a","response":{"output":"one"}}}]}),
            json!({"role":"user","id":"step-6","parts":[{"functionResponse":{"id":"b","response":{"error":"two"}}}]}),
        ];
        let at = [(5, "step-4".to_owned())];
        let mut order = std::collections::BTreeMap::from(at.clone());
        let by_mid = rows
            .iter()
            .map(|row| (row["id"].as_str().unwrap().to_owned(), row.clone()))
            .collect();
        let expected = std::iter::once(6..=7).collect::<Vec<_>>();
        assert_eq!(unanswered(ANTIGRAVITY, &at, &order, &by_mid), expected);
        order.insert(7, "step-6".into());
        assert_eq!(unanswered(ANTIGRAVITY, &at, &order, &by_mid), expected);
        order.insert(6, "step-5".into());
        assert!(unanswered(ANTIGRAVITY, &at, &order, &by_mid).is_empty());
        let results = Results::of(ANTIGRAVITY, &order, &rows);
        let entry = map_one(ANTIGRAVITY, &rows[0], 5, &Default::default(), &results)
            .unwrap()
            .unwrap();
        let value = serde_json::to_value(entry).unwrap();
        assert_eq!(value["mid"], "step-4");
        assert_eq!(value["ordinal"], 5);
        assert!(value["parts"][0].to_string().contains("\"one\""));
        assert!(value["parts"][1].to_string().contains("\"two\""));
    }

    fn left(before: u64, mid: &str) -> LeftBehind {
        LeftBehind {
            before,
            mid: mid.to_owned(),
        }
    }

    /// The index holds entries 1 to 10, the one at 3 written by the runner itself; two
    /// left-behind messages sit before the entry at 6, and one before the entry at 9. The
    /// whole-transcript read numbers 1, 2, (none), 3, 4, a 5, b 6, 7, 8, 9, c 10, 11, 12,
    /// and every ordinal maps back to the message it numbers.
    #[test]
    fn left_behind_messages_and_runner_written_entries_map_both_ways() {
        let line = Line {
            cut: 10,
            written: vec![3],
            left: vec![left(6, "a"), left(6, "b"), left(9, "c")],
            placement_probes: 3,
        };
        let mapped: Vec<Option<u64>> = (1..=11).map(|at| line.mapped(at)).collect();
        assert_eq!(
            mapped,
            [1, 2, 0, 3, 4, 7, 8, 9, 11, 12, 0]
                .into_iter()
                .enumerate()
                .map(|(n, ordinal)| (ordinal != 0 && n < 10).then_some(ordinal))
                .collect::<Vec<_>>()
        );
        for at in (1..=10).filter(|at| *at != 3) {
            assert_eq!(line.indexed(line.mapped(at).unwrap()), Some(at), "{at}");
        }
        for (ordinal, mid) in [(5, "a"), (6, "b"), (10, "c")] {
            assert_eq!(line.left_at(ordinal), Some(mid));
            assert_eq!(line.left_behind(mid), Some(ordinal));
            assert_eq!(line.indexed(ordinal), None);
        }
        assert_eq!(line.without_left_behind(7), 5);
    }
}
