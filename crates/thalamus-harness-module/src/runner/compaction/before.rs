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
//! - its ordinal is the index's, which numbers the same messages in the same order as
//!   the mapping does; the cut's ordinal, which the window knows, is checked against it;
//! - the runner's own facts about it (whether a module's send delivered it, the view a
//!   reply was written under, the sends delivered with a tool's result) are read for
//!   the messages read, as the whole-transcript read reads them for every message;
//! - a tool call whose result the host stores in a message of its own after the call
//!   (Pi does) takes its result from that later message: one of the window's messages,
//!   already read, when the call is the cut's, otherwise read too;
//! - its part numbers are the ones requests showed it under, which the runner recorded
//!   when it rendered them: the numbers the whole-transcript read gives it too, since
//!   both number every part of the session in order. A message whose recorded numbers
//!   no longer fit its parts isn't served this way.
//!
//! The window itself doesn't change: model requests still render from the messages
//! after the cut. Only the read's answer holds the entries before it.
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
    pub rows: &'a [Value],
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
        Some((mid.clone(), row.clone()))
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
        let wanted = before_window(&request, window.entries, base)
            .ok_or("the read's selector isn't one this runner knows")?;
        // The index numbers the messages before the cut as the mapping does only if it
        // gives the cut the ordinal the window starts after.
        let lineage = session.lineage.clone();
        let through = base.through.clone();
        let cut = self
            .store
            .read(session_ref, |tx| tx.entry_ordinal(&lineage, &through))
            .map_err(|_| "the runner's index is unreadable")?;
        if cut != Some(base.ordinal) {
            return Err("the runner's index doesn't number the cut as the window does");
        }
        let mut messages = 0;
        let mut before = match wanted {
            Before::Mids(mids) => {
                let at = self.indexed(session_ref, session, &mids, base)?;
                self.entries_at(session_ref, session, &at, window, &mut messages)
                    .await?
            }
            Before::Tags(tags) => {
                self.tagged_before(session_ref, session, &tags, window, &mut messages)
                    .await?
            }
            Before::From(from) => {
                self.range_before(session_ref, session, &request, from, window, &mut messages)
                    .await?
            }
        };
        // A page names the session's newest entry. The window's newest is it; a window
        // holding nothing yet leaves the cut's entry the newest.
        if window.entries.is_empty() && !before.iter().any(|entry| entry.ordinal == base.ordinal) {
            let at = [(base.ordinal, base.through.clone())];
            before.extend(
                self.entries_at(session_ref, session, &at, window, &mut messages)
                    .await?,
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

    /// The ordinal the runner's index gives each of `mids`, each one before the window
    /// after `base`'s cut, oldest first. `Err` when the index doesn't hold one there: it
    /// may be a message the index hasn't taken in yet, which only the whole transcript
    /// has.
    fn indexed(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mids: &[String],
        base: &WindowBase,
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
            match ordinal {
                Some(ordinal) if ordinal <= base.ordinal => at.push((ordinal, mid.clone())),
                _ => return Err("the read names a message the index holds nowhere before the cut"),
            }
        }
        at.sort();
        Ok(at)
    }

    /// The entries carrying part numbers `tags`, all at or below the window's checkpoint:
    /// the message each number was recorded for, read and numbered, and each number
    /// found on it.
    async fn tagged_before(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        tags: &[u64],
        window: &Window<'_>,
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
        let at = self.indexed(session_ref, session, &mids, window.base)?;
        let entries = self
            .entries_at(session_ref, session, &at, window, messages)
            .await?;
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
    /// read from the cut's own entry on reads that one message.
    async fn range_before(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        request: &ReadRequest,
        from: u64,
        window: &Window<'_>,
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
        let mut entries: Vec<Entry> = Vec::new();
        let mut next = from;
        loop {
            if entries.len() >= MOST {
                return Err("the read takes more entries before the window than one read of the whole transcript costs");
            }
            let last = next.saturating_add(page - 1).min(base.ordinal);
            let mids = self
                .store
                .read(session_ref, |tx| {
                    (next..=last)
                        .map(|ordinal| tx.entry_mid(&lineage, ordinal))
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
                .map_err(|_| "the runner's index is unreadable")?;
            let at = (next..=last)
                .zip(mids)
                .map(|(ordinal, mid)| mid.map(|mid| (ordinal, mid)))
                .collect::<Option<Vec<_>>>()
                .ok_or("the runner's index misses an entry before the cut")?;
            entries.extend(
                self.entries_at(session_ref, session, &at, window, messages)
                    .await?,
            );
            if page_ends_within(request, &entries) {
                return Ok(entries);
            }
            if last == base.ordinal {
                break;
            }
            next = last + 1;
        }
        // Every entry up to the cut was read: the numbers they carry end where the
        // window's start, as both number every part of the session in order.
        let highest = entries
            .iter()
            .filter_map(tagged)
            .map(|(_, high)| high)
            .max();
        if highest.is_some_and(|highest| highest != base.checkpoint) {
            return Err("the numbers before the cut don't end at the window's checkpoint");
        }
        Ok(entries)
    }

    /// The entries of the messages `at`, each an ordinal and message id from the runner's
    /// index, all before `window`, oldest first: read from the host, with what each one's
    /// mapping reads beside it, mapped and numbered as the whole-transcript read maps and
    /// numbers them.
    async fn entries_at(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        at: &[(u64, String)],
        window: &Window<'_>,
        messages: &mut usize,
    ) -> Result<Vec<Entry>, Why> {
        let mids: Vec<String> = at.iter().map(|(_, mid)| mid.clone()).collect();
        let mut rows = self.host_messages(session_ref, session, &mids).await?;
        *messages += mids.len();
        let mut order: BTreeMap<u64, String> = at.iter().cloned().collect();
        // A tool call whose result the host stores in a later message of its own takes
        // its result from there. The results of one model step follow it, one message
        // each, so a step with `n` calls unanswered among the messages read finds them in
        // the `n` messages after it: the window's own, already read, past the cut.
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
                        .map(|&ordinal| tx.entry_mid(&lineage, ordinal))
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
        let results = crate::neutral::pi::results(&read);
        let mut entries = Vec::with_capacity(at.len());
        for (ordinal, mid) in at {
            let entry = map_one(&session.harness, &rows[mid], *ordinal, &known, &results)?
                .ok_or("the index holds a message that is no entry")?;
            entries.push(self.numbered_as_shown(session_ref, entry)?);
        }
        Ok(entries)
    }

    /// `entry` numbered as the requests that showed it numbered it: from one below the
    /// lowest number recorded for it. An entry with no part to number needs none. `Err`
    /// when no request recorded numbers for it, or the recorded ones don't fit its parts
    /// now: only the whole transcript can number it then.
    fn numbered_as_shown(&self, session_ref: &str, entry: Entry) -> Result<Entry, Why> {
        let mut probe = entry.clone();
        crate::neutral::number(0, std::slice::from_mut(&mut probe));
        if tagged(&probe).is_none() {
            return Ok(probe);
        }
        let compaction = self
            .compaction()
            .ok_or("this module holds no compaction state")?;
        let (low, high) = compaction
            .sessions
            .shown_numbers(session_ref, &entry.mid)
            .map_err(|_| "the recorded part numbers are unreadable")?
            .filter(|(low, _)| *low > 0)
            .ok_or("no request recorded the numbers of a message before the window")?;
        let mut entry = entry;
        crate::neutral::number(low - 1, std::slice::from_mut(&mut entry));
        if tagged(&entry) != Some((low, high)) {
            return Err("a message's recorded numbers don't fit its parts");
        }
        Ok(entry)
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

/// Whether `harness` stores a tool call's result in a message of its own after the
/// call, which the call's entry takes its result from.
fn results_apart(harness: &str) -> bool {
    harness == "pi"
}

/// The messages of `at` with tool calls whose results are stored apart and aren't among
/// `rows` (the messages read, ordered by `order`): each one's ordinal and how many.
fn unanswered(
    harness: &str,
    at: &[(u64, String)],
    order: &BTreeMap<u64, String>,
    rows: &HashMap<String, Value>,
) -> Vec<(u64, usize)> {
    if !results_apart(harness) {
        return Vec::new();
    }
    let read: Vec<Value> = order.values().map(|mid| rows[mid].clone()).collect();
    let results = crate::neutral::pi::results(&read);
    at.iter()
        .filter_map(|(ordinal, mid)| {
            let known = crate::neutral::Known::default();
            let entry = crate::neutral::pi::entry(0, &rows[mid], *ordinal, &known, &results)
                .ok()
                .flatten()?;
            let calls = crate::neutral::session::mapped::tool_parts(Some(&entry))
                .filter(|(id, _)| !results.contains_key(id))
                .count();
            (calls > 0).then_some((*ordinal, calls))
        })
        .collect()
}

/// `row` as the entry that takes ordinal `ordinal`, mapped by its harness's mapping with
/// the runner's facts `known` and, where results are stored apart, `results`, the
/// results among the messages read by the call each answers. `None` for a row that is
/// no entry.
fn map_one(
    harness: &str,
    row: &Value,
    ordinal: u64,
    known: &crate::neutral::Known,
    results: &HashMap<&str, &Value>,
) -> Result<Option<Entry>, Why> {
    let mapped = match harness {
        crate::opencode2::HARNESS => crate::neutral::opencode2::entry(0, row, ordinal, known),
        "pi" => crate::neutral::pi::entry(0, row, ordinal, known, results),
        _ => return Err("no entry mapping for the session's harness"),
    };
    mapped.map_err(|_| "a message before the window can't be read as an entry")
}
