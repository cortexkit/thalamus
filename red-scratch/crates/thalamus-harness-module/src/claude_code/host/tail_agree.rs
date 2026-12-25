//! Where Claude Code's session file and the runner's stored history part, found without
//! reading the whole stored history.
//!
//! Claude Code rewrites its newest messages as a turn goes on (after a tool call it drops
//! the empty text block of the reply that made the call, keeping the reply's id; a dropped
//! turn's prompt comes back under a new id), and after a module restart the host no
//! longer knows what it handed the runner. Either way a pass must learn where the file
//! and the stored history first differ before it takes in the rest.
//!
//! The journal's settled entries, those before its newest compaction boundary, are never
//! renamed nor moved, so the two can first differ only after the newest settled entry.
//! A pass compares position by position from there, reading the stored entries back from
//! the newest in bounded pages of index rows, and from the file only the messages of that
//! stretch. When the host knows what it handed over, its fingerprints of the entries
//! since the boundary narrow the stretch to where the file changed, usually one or two
//! entries from the end. Its cost follows the history since the newest boundary at worst,
//! never the history's length: reading the runner's whole index and every message to
//! compare them held the session's journal for seconds on a long session, and refused the
//! model steps that arrived meanwhile.
//!
//! One case reaches further back: a history stored before entries were keyed by provider
//! message id names its replies by content hash. Such a name anywhere in the compared
//! stretch makes the pass compare the whole stored history once, a page at a time, and
//! store the replies again under their ids.

use std::collections::HashMap;

use serde_json::Value;

use super::{same_body, Named};
use crate::claude_code::journal::{HistoryView, Journal};
use crate::runner::store::entries::Entry;
use crate::runner::Runner;

/// Index rows read by the first page when the host knows where the file changed: a
/// rewrite touches one or two messages. Later pages ask for what is still missing, up to
/// [`MAX_PAGE`] rows.
const FIRST_PAGE: usize = 8;
const MAX_PAGE: usize = 512;

/// What a pass found.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Agreement {
    /// How many stored host entries the runner holds.
    pub(super) stored: usize,
    /// How many of the file's entries, from the first, the runner holds unchanged.
    pub(super) common: usize,
    /// How many stored entries, runner entries included, come before the first stored
    /// host entry the file no longer holds as stored, when the file continues past the
    /// agreed entries with others: the stored history is cut back to there.
    pub(super) rewrite: Option<usize>,
    /// The ordinal of the first stored entry after the agreed ones that the file still
    /// names, with other bytes.
    pub(super) changed: Option<u64>,
}

/// The stored host entries from host position `from` to the newest, oldest first.
struct StoredTail {
    first_ordinal: u64,
    host_count: usize,
    from: usize,
    entries: Vec<Entry>,
}

impl StoredTail {
    fn at(&self, position: usize) -> &Entry {
        &self.entries[position - self.from]
    }
}

/// Read the stored host entries from host position `from` to the newest, back from the
/// newest in pages of index rows, the first `first_page` rows long.
fn stored_from(
    runner: &Runner,
    session_ref: &str,
    from: usize,
    first_page: usize,
) -> Result<StoredTail, String> {
    let mut entries: Vec<Entry> = Vec::new();
    let mut before = None;
    let mut page = first_page.clamp(1, MAX_PAGE);
    loop {
        let read = runner
            .stored_entries_before(session_ref, before, page)
            .map_err(|error| error.to_string())?;
        let (first_ordinal, host_count) = (read.first_ordinal, read.host_count as usize);
        let from = from.min(host_count);
        let need = host_count - from;
        let rows = read.entries;
        let oldest = rows.first().map(|entry| entry.ordinal);
        entries.extend(
            rows.into_iter()
                .rev()
                .filter(|entry| entry.origin == "host"),
        );
        if entries.len() >= need || oldest.is_none() {
            entries.truncate(need);
            entries.reverse();
            if entries.len() != need {
                return Err(format!(
                    "the stored history holds {} host entries from position {from}, not {need}",
                    entries.len()
                ));
            }
            return Ok(StoredTail {
                first_ordinal,
                host_count,
                from,
                entries,
            });
        }
        before = oldest;
        // Runner entries among the rows take no position; ask for what is still missing,
        // and a little more.
        page = (need - entries.len() + FIRST_PAGE).min(MAX_PAGE);
    }
}

/// How many entries in a row must agree below the first difference before a pass that
/// doesn't know what it handed over (the first after a module restart) stops walking
/// back. Claude Code changes only the messages of its newest turn: it drops the empty
/// text block of a reply that made a call, merges an interrupted prompt with its marker,
/// or sends a dropped turn's prompt again under a new id, which moves every message
/// after it. A stretch of unchanged entries below the first difference is history from
/// before that turn.
const AGREED_RUN: usize = 16;

/// Compare the session file's `history` with `session_ref`'s stored host entries
/// position by position. `changed_from` is where the host's fingerprints of what it
/// handed over say the file first changed: everything before agrees. Without it (the
/// first pass after a module restart), the pass compares a stretch at the newest end,
/// widened back until [`AGREED_RUN`] entries agree below the first difference, a settled
/// entry agrees there, or the history's start is reached.
pub(super) fn agree(
    runner: &Runner,
    session_ref: &str,
    history: &HistoryView,
    named: Named,
    journal: &Journal,
    cleans_replies: bool,
    changed_from: Option<usize>,
) -> Result<Agreement, String> {
    let len = history.len();
    let settled = history.settled_len();
    let mut lo = changed_from;
    let mut band = AGREED_RUN;
    loop {
        // The first read learns how many host entries the runner holds.
        let from = match lo {
            Some(lo) => lo,
            None => {
                let held = runner
                    .stored_entries_before(session_ref, None, 0)
                    .map_err(|error| error.to_string())?
                    .host_count as usize;
                held.min(len).saturating_sub(band)
            }
        };
        let first_page = if changed_from.is_some() {
            FIRST_PAGE
        } else {
            band
        };
        let stored = stored_from(runner, session_ref, from, first_page)?;
        let lo_now = stored.from;
        let hi = stored.host_count.min(len);
        let mids: Vec<_> = (lo_now..hi).map(|at| named.mid(history, at)).collect();
        let mids: Vec<&str> = mids.iter().map(AsRef::as_ref).collect();
        let bodies: HashMap<String, Value> = if mids.is_empty() {
            HashMap::new()
        } else {
            journal.bodies(&mids).map_err(|error| error.to_string())?
        };
        let agrees = |at: usize| {
            let held = stored.at(at);
            named.mid(history, at) == held.mid
                && bodies
                    .get(&held.mid)
                    .is_some_and(|body| same_body(held, body, cleans_replies))
        };
        // A reply stored under its content hash: the whole stored history is compared.
        let hash_named = (lo_now..hi).any(|at| {
            let held = &stored.at(at).mid;
            !named.hash_ids && history.mid(at) != *held && history.hash_mid(at) == *held
        });
        let common = (lo_now..hi).find(|&at| !agrees(at)).unwrap_or(hi);
        let enough = lo_now == 0
            || (!hash_named
                && (changed_from.is_some()
                    || common - lo_now >= AGREED_RUN
                    || (lo_now < settled && common > lo_now)));
        if !enough {
            lo = Some(if hash_named {
                0
            } else {
                band *= 2;
                hi.saturating_sub(band)
            });
            continue;
        }
        let rewrite = (common < stored.host_count && common < len)
            .then(|| (stored.at(common).ordinal - stored.first_ordinal) as usize);
        let changed = (common..hi).find_map(|at| {
            let held = stored.at(at);
            let body = bodies.get(&held.mid)?;
            (!same_body(held, body, cleans_replies)).then_some(held.ordinal)
        });
        return Ok(Agreement {
            stored: stored.host_count,
            common,
            rewrite,
            changed,
        });
    }
}
