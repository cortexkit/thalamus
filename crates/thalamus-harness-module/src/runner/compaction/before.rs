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
//!   session's line ([`Line`]), and a runner-written entry is never served. The cut's
//!   ordinal, which the window knows, is checked against the one the index gives it so;
//! - the runner's own facts about it (whether a module's send delivered it, the view a
//!   reply was written under, the sends delivered with a tool's result) are read for
//!   the messages read, as the whole-transcript read reads them for every message;
//! - a tool call whose result the host stores in a later message (Pi stores each result in
//!   a message of its own, Claude Code all of an answer's in the message after it) takes
//!   its result from that later message: one of the window's messages, already read, when
//!   the call is the cut's, otherwise read too;
//! - its part numbers are the ones the whole-transcript read gives it, which numbers
//!   every part of the session in order ([`Numbering`]). The window's base records the
//!   highest number up to the cut, so the messages that end at the cut take the numbers
//!   just below it, one after another. Any other message takes the numbers requests
//!   showed it under, which the runner recorded when it rendered them. The one exception
//!   is the cut message of a session's move, whose numbers no request may have shown:
//!   it takes the numbers the first whole-transcript read that served it gave it, which
//!   the runner recorded then ([`Runner::record_moved_cut`]). A message whose recorded
//!   numbers don't fit its parts, or disagree with the base, isn't served this way.
//!
//! The window itself doesn't change: model requests still render from the messages
//! after the cut. Only the read's answer holds the entries before it.
//!
//! A message is read as the row the whole-transcript read maps: the host's own message
//! (OpenCode 2), the harness's stored message (Pi), or, on Claude Code, whose host serves a
//! message as the body a model request carried, its row from the session file's journal
//! ([`super::super::host::Host::transcript_rows`]).
//!
//! Whenever any of that can't be established, the caller reads the whole transcript.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use cortexkit_role_compaction::read::{Entry, ReadRequest, Select};
use serde_json::Value;

use super::{span, tagged, Runner, SessionRecord};
use crate::neutral::serve::{before_window, page_ends_within, Before};
use crate::neutral::views::WindowBase;

/// How many entries an `after` read takes at most from the index at a time: one more
/// than the read's own count, so the page knows whether another entry follows it, but
/// never more than this.
const PAGE: u64 = 64;

/// The most entries before the window one read is served by reading them one by one.
/// Past this, one read of the whole transcript, which the host serves in large pages,
/// costs about as much.
const MOST: usize = 1_000;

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

/// The lowest and highest part numbers requests recorded for a message, if any did.
type Recorded = Option<(u64, u64)>;

/// How the runner's index numbers the session's line up to the window's cut, against the
/// ordinals the whole-transcript read gives the same messages. The index numbers every
/// entry it holds, one after another; the whole-transcript read numbers only the host's
/// messages, which leave out the entries the runner wrote itself. So the host message the
/// index holds at ordinal `i` takes `i` less the runner-written entries before it.
struct Line {
    /// The cut's ordinal in the index.
    cut: u64,
    /// The index ordinals of the runner-written entries at or before the cut, lowest
    /// first.
    written: Vec<u64>,
}

impl Line {
    /// The ordinal the whole-transcript read gives the index's entry at `indexed`, at or
    /// before the cut. `None` for a runner-written entry, which that read doesn't hold, and
    /// for an entry after the cut, which this line doesn't count up to.
    fn mapped(&self, indexed: u64) -> Option<u64> {
        if indexed > self.cut {
            return None;
        }
        let before = self.written.partition_point(|&written| written < indexed);
        if self.written.get(before) == Some(&indexed) {
            return None;
        }
        Some(indexed - before as u64)
    }

    /// The index ordinal of the host message the whole-transcript read gives ordinal
    /// `mapped`, at or before the cut's: each runner-written entry at or before it moves it
    /// one further on.
    fn indexed(&self, mapped: u64) -> u64 {
        let mut at = mapped;
        for &written in &self.written {
            if written > at {
                break;
            }
            at += 1;
        }
        at
    }
}

/// How the whole-transcript read numbers the parts of the messages up to a window's cut,
/// as far as the window's base and the session's move tell without reading them all.
///
/// The whole transcript numbers every part one above the part before it, from 1. A
/// session moved here from another host is the exception
/// ([`crate::neutral::number_session`]): its moved history, up to the move's own cut,
/// keeps those positional numbers, and the parts after that cut are numbered from one
/// above the checkpoint its provider gave. The window's base records the highest number
/// up to its cut, so the parts after the move's cut (every part, on a session that didn't
/// move) end at the base's checkpoint, one after another: a run of messages ending at
/// the cut takes the numbers just below it. A moved history's positional numbers count
/// every part before them, which only the whole transcript holds, so a message there
/// takes the numbers recorded for it: by a request that showed it, or, for the move's
/// cut message, by a whole-transcript read that served it
/// ([`Runner::record_moved_cut`]).
struct Numbering {
    /// The ordinal of the window's cut, and the highest number up to it.
    cut: u64,
    checkpoint: u64,
    /// On a session that moved here: the ordinal of the move's cut, at or before the
    /// window's, and the checkpoint its provider gave.
    moved: Option<(u64, u64)>,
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
            self.checkpoint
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

    /// The entries of `read`, every one from some ordinal up to the cut's, oldest first,
    /// numbered: those after the move's cut (all of them, on a session that didn't move)
    /// take the numbers just below the base's checkpoint, one after another; a moved
    /// history's take the numbers recorded for them, which follow one another too.
    fn through_cut(&self, read: Vec<(Entry, Recorded)>) -> Result<Vec<Entry>, Why> {
        let (mut entries, recorded): (Vec<Entry>, Vec<Recorded>) = read.into_iter().unzip();
        let split = entries.partition_point(|entry| !self.below_checkpoint(entry.ordinal));
        let after = &mut entries[split..];
        crate::neutral::number(0, after);
        let count = after
            .iter()
            .filter_map(tagged)
            .map(|(_, high)| high)
            .max()
            .unwrap_or(0);
        let below = self
            .checkpoint
            .checked_sub(count)
            .ok_or("the window's checkpoint is below the numbers of the messages before it")?;
        crate::neutral::number(below, after);
        // A run reaching back past the move's cut holds every part after that cut, so its
        // numbers start just above the provider's checkpoint.
        if let Some((_, provided)) = self.moved.filter(|_| split > 0 && !after.is_empty()) {
            if below != provided {
                return Err(
                    "the numbers after a move's cut don't start above its provider's checkpoint",
                );
            }
        }
        for (entry, recorded) in entries[split..].iter().zip(&recorded[split..]) {
            self.check(entry, *recorded)?;
        }
        let mut last = None;
        for (entry, recorded) in entries[..split].iter_mut().zip(&recorded[..split]) {
            *entry = self.one(entry.clone(), *recorded)?;
            if let Some((low, high)) = tagged(entry) {
                if last.is_some_and(|last: u64| low != last + 1) {
                    return Err("the recorded numbers of a moved history's messages don't follow one another");
                }
                last = Some(high);
            }
        }
        Ok(entries)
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
    /// own: see the module doc. `Err` says why they can't be read alone, and the caller
    /// reads the whole transcript instead.
    pub(super) async fn read_before_window(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        params: &Value,
        window: &Window<'_>,
    ) -> Result<ReadBefore, Why> {
        let _span = span("read_before_window");
        let base = window.base;
        let request: ReadRequest = cortexkit_role_compaction::wire::params(params.clone())
            .map_err(|_| "the read doesn't decode")?;
        // The same page ceilings as a read inside the window gets (`neutral::serve`).
        let request = crate::neutral::read::within_page_limits(request);
        let wanted = before_window(&request, window.entries, base)
            .ok_or("the read's selector isn't one this runner knows")?;
        // The index numbers the messages before the cut as the mapping does, once the
        // entries the runner wrote itself are left out ([`Line`]), only if that gives the
        // cut the ordinal the window starts after.
        let lineage = session.lineage.clone();
        let through = base.through.clone();
        let line = self
            .store
            .read(session_ref, |tx| {
                let Some(cut) = tx.entry_ordinal(&lineage, &through)? else {
                    return Ok(None);
                };
                let written = tx.runner_written_through(&lineage, cut)?;
                Ok(Some(Line { cut, written }))
            })
            .map_err(|_| "the runner's index is unreadable")?;
        let Some(line) = line.filter(|line| line.mapped(line.cut) == Some(base.ordinal)) else {
            return Err("the runner's index doesn't number the cut as the window does");
        };
        let numbering = self.numbering(session_ref, session, base, &line)?;
        let mut messages = 0;
        let mut before = match wanted {
            Before::Mids(mids) => {
                let at = self.indexed(session_ref, session, &mids, &line)?;
                numbering.each(
                    self.entries_at(session_ref, session, &at, window, &line, &mut messages)
                        .await?,
                )?
            }
            Before::Tags(tags) => {
                self.tagged_before(
                    session_ref,
                    session,
                    &tags,
                    window,
                    &line,
                    &numbering,
                    &mut messages,
                )
                .await?
            }
            Before::From(from) => {
                self.range_before(
                    session_ref,
                    session,
                    &request,
                    from,
                    window,
                    &line,
                    &numbering,
                    &mut messages,
                )
                .await?
            }
        };
        // A page names the session's newest entry. The window's newest is it; a window
        // holding nothing yet leaves the cut's entry the newest.
        if window.entries.is_empty() && !before.iter().any(|entry| entry.ordinal == base.ordinal) {
            let at = [(base.ordinal, base.through.clone())];
            before.extend(
                numbering.each(
                    self.entries_at(session_ref, session, &at, window, &line, &mut messages)
                        .await?,
                )?,
            );
        }
        before.sort_by_key(|entry| entry.ordinal);
        before.dedup_by_key(|entry| entry.ordinal);
        before.extend(window.entries.iter().cloned());
        Ok(ReadBefore {
            entries: before,
            messages,
        })
    }

    /// Record the numbers the whole transcript gave the cut message of the session's move,
    /// once `answer`, a call the whole transcript (`entries`) answered, served that
    /// message, unless something recorded its numbers already.
    ///
    /// A session moved here keeps positional numbers for its moved history
    /// ([`crate::neutral::number_session`]). When its first step here renders from its
    /// moved view, no request ever shows those numbers, so none records them, and only
    /// the whole transcript gives them. A provider reads the move's cut message, the
    /// newest summary's end, and pages from it on, every time it sets the session up.
    /// With its numbers recorded, [`Numbering::one`] numbers it on its own, and those
    /// reads stop reading the whole transcript.
    ///
    /// Only that one message is recorded, because no revert can make its record wrong:
    /// a revert that removes it takes it out of the runner's index, and one that drops
    /// some of its parts leaves the recorded numbers no longer fitting them
    /// ([`Numbering::check`]). The moved messages before it are different. A revert that
    /// removes the move's cut renumbers every one of them that stays above the provider's
    /// checkpoint. Reverts leave recorded numbers in place, and a request records only the
    /// newest messages back to the first one already recorded, so a record of theirs
    /// would go on naming the old numbers.
    ///
    /// The record holds from time 0, older than any request's. The provider's checkpoint
    /// can sit below the positional numbers, so one number can name a moved part and a
    /// part after the move's cut. A request's record of the later part then stays what
    /// that number names for every request after it.
    pub(super) fn record_moved_cut(&self, session_ref: &str, entries: &[Entry], answer: &Value) {
        if let Err(error) = self.try_record_moved_cut(session_ref, entries, answer) {
            tracing::warn!(target: "compaction", session = %session_ref, %error,
                "the numbers a whole-transcript read gave a moved session's cut message weren't recorded");
        }
    }

    /// [`Self::record_moved_cut`]. `Err` when the session's compaction state can't be
    /// read or written.
    fn try_record_moved_cut(
        &self,
        session_ref: &str,
        entries: &[Entry],
        answer: &Value,
    ) -> Result<(), String> {
        let Some(compaction) = self.compaction() else {
            return Ok(());
        };
        let Some(moved) = compaction.sessions.moved(session_ref)? else {
            return Ok(());
        };
        let served = answer["entries"].as_array().is_some_and(|served| {
            served
                .iter()
                .any(|entry| entry["mid"] == moved.through.as_str())
        });
        if !served {
            return Ok(());
        }
        // Not among the entries when a revert removed it.
        let Some(cut) = entries.iter().find(|entry| entry.mid == moved.through) else {
            return Ok(());
        };
        let Some((low, high)) = tagged(cut) else {
            return Ok(());
        };
        if compaction
            .sessions
            .shown_numbers(session_ref, &moved.through)?
            .is_some()
        {
            return Ok(());
        }
        compaction
            .sessions
            .record_numbers(session_ref, 0, std::slice::from_ref(cut))?;
        tracing::info!(target: "compaction", session = %session_ref, mid = %moved.through,
            low, high, "recorded the numbers a whole-transcript read gave a moved session's cut message");
        Ok(())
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
                    .map_err(|_| "the runner's index is unreadable")?
                    .and_then(|at| line.mapped(at))
                    .ok_or("a moved session's own cut isn't at or before the window's")?;
                Some((at, moved.checkpoint))
            }
        };
        Ok(Numbering {
            cut: base.ordinal,
            checkpoint: base.checkpoint,
            moved,
        })
    }

    /// The ordinal the whole-transcript read gives each of `mids`, each one at or before
    /// the window's cut on `line`, oldest first. `Err` when the index doesn't hold one
    /// there: it may be a message the index hasn't taken in yet, which only the whole
    /// transcript has, or an entry the runner wrote itself, which that read doesn't hold.
    fn indexed(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mids: &[String],
        line: &Line,
    ) -> Result<Vec<(u64, String)>, Why> {
        let lineage = session.lineage.clone();
        let ordinals = self
            .store
            .read(session_ref, |tx| {
                mids.iter()
                    .map(|mid| tx.entry_ordinal(&lineage, mid))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(|_| "the runner's index is unreadable")?;
        let mut at = Vec::with_capacity(mids.len());
        for (mid, ordinal) in mids.iter().zip(ordinals) {
            match ordinal.and_then(|ordinal| line.mapped(ordinal)) {
                Some(ordinal) => at.push((ordinal, mid.clone())),
                _ => return Err("the read names a message the index holds nowhere before the cut"),
            }
        }
        at.sort();
        Ok(at)
    }

    /// The entries carrying part numbers `tags`, all at or below the window's checkpoint:
    /// the message each number was recorded for, read and numbered, and each number
    /// found on it.
    #[allow(clippy::too_many_arguments)]
    async fn tagged_before(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        tags: &[u64],
        window: &Window<'_>,
        line: &Line,
        numbering: &Numbering,
        messages: &mut usize,
    ) -> Result<Vec<Entry>, Why> {
        let compaction = self
            .compaction()
            .ok_or("this module holds no compaction state")?;
        // A session moved here keeps the numbers its history had before the move and
        // numbers what came after from its provider's checkpoint, so one number can name
        // a part on each side; only the whole transcript has both.
        if compaction
            .sessions
            .moved(session_ref)
            .map_err(|_| "the session's compaction state is unreadable")?
            .is_some()
        {
            return Err("a moved session can give one number to two parts");
        }
        let mut mids = BTreeSet::new();
        for &tag in tags {
            // The newest record of each number: what it names now.
            let (mid, _) = compaction
                .sessions
                .numbered(session_ref, tag, u64::MAX)
                .map_err(|_| "the recorded part numbers are unreadable")?
                .ok_or("the read names a number no request recorded")?;
            mids.insert(mid);
        }
        let mids: Vec<String> = mids.into_iter().collect();
        let at = self.indexed(session_ref, session, &mids, line)?;
        let entries = numbering.each(
            self.entries_at(session_ref, session, &at, window, line, messages)
                .await?,
        )?;
        let carried = |tag: u64| {
            entries
                .iter()
                .any(|entry| entry.parts.iter().any(|part| part.tag == Some(tag)))
        };
        if !tags.iter().all(|&tag| carried(tag)) {
            return Err("a number isn't on the message it was recorded for");
        }
        Ok(entries)
    }

    /// The entries from ordinal `from` on, before the window, read a page at a time until
    /// the `after` read `request` fills its page inside them, or the cut is reached. A
    /// read from the cut's own entry on reads that one message. While every entry read
    /// can be numbered on its own ([`Numbering::one`]), the page may end before the cut;
    /// otherwise every entry up to the cut is read, and numbered from the cut down
    /// ([`Numbering::through_cut`]). Ordinals are the whole-transcript read's; each is
    /// looked up in the index at the ordinal `line` gives it there, so the entries the
    /// runner wrote itself are passed over.
    #[allow(clippy::too_many_arguments)]
    async fn range_before(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        request: &ReadRequest,
        from: u64,
        window: &Window<'_>,
        line: &Line,
        numbering: &Numbering,
        messages: &mut usize,
    ) -> Result<Vec<Entry>, Why> {
        let base = window.base;
        let limit = match &request.select {
            Select::After { limit, .. } => *limit,
            _ => None,
        };
        // A read with neither a count nor a size to stop at takes every entry up to the
        // cut.
        let span = base.ordinal.saturating_sub(from) + 1;
        if limit.is_none() && request.max_bytes.is_none() && span > MOST as u64 {
            return Err("the read takes more entries before the window than one read of the whole transcript costs");
        }
        let page = limit.map_or(PAGE, |limit| limit.saturating_add(1).clamp(1, PAGE));
        let lineage = session.lineage.clone();
        // Every entry read, oldest first, with the numbers recorded for it; and the same
        // entries each numbered on its own, while every one of them can be.
        let mut read: Vec<(Entry, Recorded)> = Vec::new();
        let mut alone: Option<Vec<Entry>> = Some(Vec::new());
        let mut next = from;
        loop {
            if read.len() >= MOST {
                return Err("the read takes more entries before the window than one read of the whole transcript costs");
            }
            let last = next.saturating_add(page - 1).min(base.ordinal);
            let mids = self
                .store
                .read(session_ref, |tx| {
                    (next..=last)
                        .map(|ordinal| tx.entry_mid(&lineage, line.indexed(ordinal)))
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
                .map_err(|_| "the runner's index is unreadable")?;
            let at = (next..=last)
                .zip(mids)
                .map(|(ordinal, mid)| mid.map(|mid| (ordinal, mid)))
                .collect::<Option<Vec<_>>>()
                .ok_or("the runner's index misses an entry before the cut")?;
            let page = self
                .entries_at(session_ref, session, &at, window, line, messages)
                .await?;
            alone = alone.and_then(|mut numbered| {
                numbered.extend(numbering.each(page.clone()).ok()?);
                Some(numbered)
            });
            read.extend(page);
            if alone
                .as_ref()
                .is_some_and(|numbered| page_ends_within(request, numbered))
            {
                return Ok(alone.unwrap_or_default());
            }
            if last == base.ordinal {
                break;
            }
            next = last + 1;
        }
        // Every entry from `from` up to the cut was read.
        numbering.through_cut(read)
    }

    /// The entries of the messages `at`, each the ordinal the whole-transcript read gives
    /// it and its message id, all before `window`, oldest first, each with the numbers
    /// requests recorded for it: read from the host, with what each one's mapping reads
    /// beside it, and mapped as the whole-transcript read maps them. Their parts aren't
    /// numbered yet ([`Numbering`]). A message after one of them is found in the index at
    /// the ordinal `line` gives it there.
    async fn entries_at(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        at: &[(u64, String)],
        window: &Window<'_>,
        line: &Line,
        messages: &mut usize,
    ) -> Result<Vec<(Entry, Recorded)>, Why> {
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
        // Those past the cut are the window's own, already read; the window may end
        // before all `n`, and the messages it holds may already settle every call.
        let waiting = unanswered(&session.harness, at, &order, &rows);
        if !waiting.is_empty() {
            let wanted: BTreeSet<u64> = waiting
                .iter()
                .flat_map(|&(ordinal, calls)| ordinal + 1..=ordinal + calls as u64)
                .filter(|ordinal| !order.contains_key(ordinal))
                .collect();
            let (inside, outside): (Vec<u64>, Vec<u64>) = wanted
                .into_iter()
                .partition(|ordinal| *ordinal > window.base.ordinal);
            let newest = window
                .entries
                .last()
                .map_or(window.base.ordinal, |e| e.ordinal);
            for ordinal in inside.into_iter().filter(|ordinal| *ordinal <= newest) {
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
                        .map(|&ordinal| tx.entry_mid(&lineage, line.indexed(ordinal)))
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
                .map_err(|_| "the runner's index is unreadable")?;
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
            if !unanswered(&session.harness, at, &order, &rows).is_empty() {
                return Err("a tool call's result isn't in the messages after it");
            }
        }
        // Every message read, oldest first: what the runner's facts are read for, and
        // where results are taken from.
        let read: Vec<Value> = order.values().map(|mid| rows[mid].clone()).collect();
        let known = self
            .compaction_known(session_ref, session, &read)
            .await
            .map_err(|_| "the runner's facts about the messages are unreadable")?;
        let results = Results::of(&session.harness, &order, &read);
        let compaction = self
            .compaction()
            .ok_or("this module holds no compaction state")?;
        let mut entries = Vec::with_capacity(at.len());
        for (ordinal, mid) in at {
            let entry = map_one(&session.harness, &rows[mid], *ordinal, &known, &results)?
                .ok_or("the index holds a message that is no entry")?;
            let recorded = compaction
                .sessions
                .shown_numbers(session_ref, mid)
                .map_err(|_| "the recorded part numbers are unreadable")?
                .filter(|(low, _)| *low > 0);
            entries.push((entry, recorded));
        }
        Ok(entries)
    }

    /// Messages `mids` of the session, by id, each as [`Self::host_rows`] gives it: from
    /// the host one by one, or from the harness's store for a host that doesn't serve a
    /// message (Pi, whose extension hands messages over as they finish). `Err` when one
    /// can't be read, or isn't there.
    async fn host_messages(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mids: &[String],
    ) -> Result<HashMap<String, Value>, Why> {
        if mids.is_empty() {
            return Ok(HashMap::new());
        }
        let host = self
            .host_for(session)
            .map_err(|_| "the session has no host")?;
        let handle = session
            .host
            .as_ref()
            .ok_or("the session's host isn't running")?;
        let _span = span("host_messages");
        // Claude Code serves a message as the body a model request carried it in, not as
        // the row its compaction maps: those rows come from the session file's journal,
        // read for these messages alone.
        if session.harness == crate::claude_code::HARNESS {
            let wanted: Vec<&str> = mids.iter().map(String::as_str).collect();
            let rows = host
                .transcript_rows(&session.key, &handle.id, &wanted)
                .await
                .map_err(|_| "the host's messages are unreadable")?;
            if !mids.iter().all(|mid| rows.contains_key(mid)) {
                return Err("the host doesn't hold a message the index names");
            }
            return Ok(rows);
        }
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
        let mut rows = HashMap::with_capacity(mids.len());
        for (mid, found) in mids.iter().zip(found) {
            match found {
                Ok(Some(raw)) => {
                    let row = serde_json::from_str(raw.get())
                        .map_err(|_| "a message the host served isn't JSON")?;
                    rows.insert(mid.clone(), row);
                }
                Ok(None) => return Err("the host doesn't hold a message the index names"),
                Err(thalamus_harness::read_surface::ReadError::Unsupported) => {
                    return self.stored_messages(session_ref, mids).await;
                }
                Err(_) => return Err("the host's messages are unreadable"),
            }
        }
        Ok(rows)
    }

    /// [`Self::host_messages`] from the harness's store, where the session's locator
    /// says its messages are.
    async fn stored_messages(
        &self,
        session_ref: &str,
        mids: &[String],
    ) -> Result<HashMap<String, Value>, Why> {
        let reader = self
            .store
            .read(session_ref, |tx| tx.content_reader())
            .map_err(|_| "the harness's store is unreadable")?;
        let wanted = mids.to_vec();
        let found = tokio::task::spawn_blocking(move || {
            let mids: Vec<&str> = wanted.iter().map(String::as_str).collect();
            reader.messages(&mids)
        })
        .await
        .map_err(|_| "the harness's store read stopped")?
        .map_err(|_| "the harness's store is unreadable")?;
        if !mids.iter().all(|mid| found.contains_key(mid)) {
            return Err("the harness's store doesn't hold a message the index names");
        }
        Ok(found)
    }
}

/// The messages of `at` with tool calls whose results are stored in later messages and
/// aren't among `rows` (the messages read, ordered by `order`): each one's ordinal and how
/// many messages after it hold them. Pi stores each result in a message of its own, one
/// after another; Claude Code stores every result of an answer's calls in the one message
/// right after the answer.
fn unanswered(
    harness: &str,
    at: &[(u64, String)],
    order: &BTreeMap<u64, String>,
    rows: &HashMap<String, Value>,
) -> Vec<(u64, usize)> {
    if harness != "pi" && harness != crate::claude_code::HARNESS {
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
            let calls = crate::neutral::session::mapped::tool_parts(Some(&entry))
                .filter(|(id, call)| !results.answers(mid, id, call))
                .count();
            match harness {
                "pi" => (calls > 0).then_some((*ordinal, calls)),
                _ => (calls > 0).then_some((*ordinal, 1)),
            }
        })
        .collect()
}

/// The tool results among the messages read, by the call each answers, as the harness's
/// whole-transcript mapping takes them from beside a call's message.
enum Results<'a> {
    /// Pi's, by the call's id.
    Pi(HashMap<&'a str, &'a Value>),
    /// Claude Code's, by the call's key ([`crate::neutral::claude_code::call_key`]).
    ClaudeCode(HashMap<String, &'a Value>),
    /// None: the harness keeps a call's result in the call's own message.
    Within,
}

impl<'a> Results<'a> {
    /// The results among `read`, the messages read, oldest first, each at the ordinal
    /// `order` gives it. Pi's are taken from each run of messages that follow one another
    /// with nothing left out between them: whether a call Pi closed without a result is
    /// closed shows only in the messages right after its own.
    fn of(harness: &str, order: &BTreeMap<u64, String>, read: &'a [Value]) -> Self {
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
            crate::claude_code::HARNESS => {
                Self::ClaudeCode(crate::neutral::claude_code::results(read))
            }
            _ => Self::Within,
        }
    }

    /// Whether the result of the call a tool part of message `mid` makes is among them:
    /// `id` is the part's id and `call` its call's id.
    fn answers(&self, mid: &str, id: &str, call: &str) -> bool {
        match self {
            Self::Pi(results) => results.contains_key(id),
            Self::ClaudeCode(results) => {
                results.contains_key(&crate::neutral::claude_code::call_key(mid, call))
            }
            Self::Within => true,
        }
    }
}

/// `row` as the entry that takes ordinal `ordinal`, mapped by its harness's mapping with
/// the runner's facts `known` and `results`, the results among the messages read. `None`
/// for a row that is no entry.
fn map_one(
    harness: &str,
    row: &Value,
    ordinal: u64,
    known: &crate::neutral::Known,
    results: &Results<'_>,
) -> Result<Option<Entry>, Why> {
    let mapped = match (harness, results) {
        (crate::opencode2::HARNESS, _) => crate::neutral::opencode2::entry(0, row, ordinal, known),
        ("pi", Results::Pi(results)) => crate::neutral::pi::entry(0, row, ordinal, known, results),
        (crate::claude_code::HARNESS, Results::ClaudeCode(results)) => {
            crate::neutral::claude_code::entry(0, row, ordinal, known, results)
        }
        _ => return Err("no entry mapping for the session's harness"),
    };
    mapped.map_err(|_| "a message before the window can't be read as an entry")
}
