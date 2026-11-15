//! A check, in the shadow of every read of a session's entries, that the part numbers the
//! runner's index holds for each message (`runner::store::message_numbers`) are the ones
//! mapping gives it.
//!
//! The index's numbers are written as each message is taken in, from that message alone;
//! a read maps the session's window (or the whole session) and numbers every part in
//! order. A read before the window numbers its messages from the index's numbers
//! (`before`); this check shows them right on live sessions for every other read too: a
//! message whose stored numbers differ from the mapped ones is
//! logged once per module run (`message numbers differ`, with both pairs and no content)
//! and counted in the module's health (`message_numbers_differ`). Agreement logs
//! nothing. A message with no row yet is no difference.
//!
//! The check reads the store only, and only for messages it hasn't seen agree in this
//! run, so a model request reads the rows of its new messages alone. The one write it
//! makes is the window's rows a session doesn't have yet (one that existed before the
//! index held numbers, or whose newest messages lost the rows they would follow): from
//! the window's mapped numbers, once, after which each new message follows them.

use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};

use cortexkit_role_compaction::read::Entry;

use super::{tagged, Runner, SessionRecord};
use crate::runner::store::message_numbers::{Numbers, Stored};

/// What the check remembers within a module run, by session.
#[derive(Default)]
pub(crate) struct Checks {
    /// Each message and numbers the index was found to agree with, or already reported
    /// differing from, as a hash: such a message isn't read again while mapping gives it
    /// the same numbers.
    seen: std::sync::Mutex<HashMap<String, HashSet<u64>>>,
    /// The messages a difference was logged for, as a hash of their id.
    reported: std::sync::Mutex<HashMap<String, HashSet<u64>>>,
    /// How many messages were found to differ.
    differ: AtomicU64,
}

impl Checks {
    /// How many messages this run found the index's numbers of to differ from mapping's.
    pub(crate) fn differ(&self) -> u64 {
        self.differ.load(Ordering::Relaxed)
    }
}

fn hash_of(value: impl Hash) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

impl Runner {
    /// Compare the numbers `entries` (numbered, as a read maps them) carry with the ones
    /// the index holds for the same messages (see the module doc). With `seed`, `entries`
    /// are the session's window, and the rows of its messages the index lacks are written
    /// from them.
    pub(super) fn check_message_numbers(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        entries: &[Entry],
        seed: bool,
    ) {
        let checks = &self.message_numbers;
        let mapped: Vec<(&str, Numbers, u64)> = entries
            .iter()
            .map(|entry| {
                let numbers = tagged(entry);
                (entry.mid.as_str(), numbers, hash_of((&entry.mid, numbers)))
            })
            .collect();
        let fresh: Vec<&(&str, Numbers, u64)> = {
            let seen = checks.seen.lock().unwrap_or_else(|p| p.into_inner());
            let seen = seen.get(session_ref);
            mapped
                .iter()
                .filter(|(.., key)| !seen.is_some_and(|seen| seen.contains(key)))
                .collect()
        };
        if fresh.is_empty() {
            return;
        }
        let mids: Vec<&str> = fresh.iter().map(|(mid, ..)| *mid).collect();
        let stored = match self.store.read(session_ref, |tx| tx.message_numbers(&mids)) {
            Ok(stored) => stored,
            Err(error) => {
                tracing::debug!(target: "compaction", session = session_ref, %error,
                    "the index's message numbers weren't read to compare");
                return;
            }
        };
        let mut agreed = Vec::new();
        let mut missing = false;
        for ((mid, numbers, key), stored) in fresh.iter().zip(stored) {
            match stored {
                Stored::NotIndexed => {}
                Stored::NoRow => missing = true,
                Stored::Row(row) if row == *numbers => agreed.push(*key),
                Stored::Row(row) => {
                    agreed.push(*key);
                    let first = checks
                        .reported
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .entry(session_ref.to_owned())
                        .or_default()
                        .insert(hash_of(mid));
                    if first {
                        checks.differ.fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(target: "compaction", session = session_ref, mid = *mid,
                            mapped_low = numbers.map(|(low, _)| low),
                            mapped_high = numbers.map(|(_, high)| high),
                            stored_low = row.map(|(low, _)| low),
                            stored_high = row.map(|(_, high)| high),
                            "message numbers differ");
                    }
                }
            }
        }
        checks
            .seen
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(session_ref.to_owned())
            .or_default()
            .extend(agreed);
        if seed && missing {
            let mapped = numbered(entries);
            let lineage = session.lineage.clone();
            self.write_message_numbers(session_ref, |tx| {
                tx.seed_message_numbers(&lineage, &mapped, false)
            });
            // The window's rows are what the fill of the older messages counts down from;
            // a window from the session's first message leaves nothing older.
            if entries.first().is_some_and(|entry| entry.ordinal > 1) {
                self.queue_number_fill(session_ref, super::number_fill::Priority::Background);
            }
        }
    }

    /// The rows of a moved session's window once its first view installed: `entries`, the
    /// messages after the move's cut `through`, numbered from above the provider's
    /// checkpoint, replace the rows intake gave them, which counted on from the moved
    /// history. The cut's own row goes: the message after it must start above the
    /// checkpoint, not after the cut's positional numbers, so one that wasn't taken in yet
    /// finds no row to follow and is written from the window that next maps it. The cut's
    /// row is one of the moved history's, below the cut, which the index needn't hold.
    pub(super) fn number_moved_window(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        through: &str,
        entries: &[Entry],
    ) {
        let mapped = numbered(entries);
        let lineage = session.lineage.clone();
        self.write_message_numbers(session_ref, |tx| {
            let forgotten = tx.forget_message_numbers(through)?;
            Ok(forgotten + tx.seed_message_numbers(&lineage, &mapped, true)?)
        });
        self.queue_number_fill(session_ref, super::number_fill::Priority::Background);
    }

    /// Make `write`, a write of the index's message numbers, which answers how many rows
    /// it changed. A failure is logged and left: a read that finds a row missing waits for
    /// the fill of old part numbers to write it.
    fn write_message_numbers(
        &self,
        session_ref: &str,
        write: impl FnOnce(&mut crate::runner::store::Tx<'_>) -> rusqlite::Result<usize>,
    ) {
        match self.store.write(session_ref, write) {
            Ok(written) => {
                tracing::debug!(target: "compaction", session = session_ref, written,
                    "wrote the index's message numbers from a mapped window");
            }
            Err(error) => {
                tracing::warn!(target: "compaction", session = session_ref, %error,
                    "the index's message numbers weren't written from a mapped window");
            }
        }
    }
}

/// Each of `entries`' message id and numbers.
fn numbered(entries: &[Entry]) -> Vec<(String, Numbers)> {
    entries
        .iter()
        .map(|entry| (entry.mid.clone(), tagged(entry)))
        .collect()
}

#[cfg(test)]
impl Runner {
    /// Whether every message the whole session maps to an entry has a row in the index's
    /// numbers table holding the numbers that mapping gives it, and every other row is
    /// an entry the runner wrote itself, with no number. Answers how many messages were
    /// compared, or what differs. For the tests on real hosts, whose intake runs as the
    /// host hands messages over.
    pub(in crate::runner) async fn numbers_against_the_whole_read(
        &self,
        session_ref: &str,
    ) -> Result<usize, String> {
        let session = self
            .session(session_ref)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("no session")?;
        let (_, entries, _) = self
            .whole_transcript(session_ref, &session)
            .await
            .map_err(|refusal| format!("{refusal:?}"))?;
        let rows = self
            .store
            .read(session_ref, |tx| tx.message_number_rows())
            .map_err(|error| error.to_string())?;
        let whole = numbered(&entries);
        if !whole.iter().any(|(_, numbers)| numbers.is_some()) {
            return Err(format!("the session numbers no part: {whole:?}"));
        }
        for (mid, numbers) in &whole {
            let row = rows.iter().find(|(_, row_mid, _)| row_mid == mid);
            if row.map(|(_, _, row)| row) != Some(numbers) {
                return Err(format!(
                    "{mid}: whole read {numbers:?}, row {row:?}; rows {rows:?}"
                ));
            }
        }
        for (ordinal, mid, numbers) in &rows {
            if numbers.is_some() && !whole.iter().any(|(whole_mid, _)| whole_mid == mid) {
                return Err(format!(
                    "row {ordinal} names {mid}, no entry of the session"
                ));
            }
        }
        Ok(whole.len())
    }

    /// [`Self::numbers_against_the_whole_read`], asked again for up to 30 seconds while
    /// a host's intake may still be taking the newest messages in.
    pub(in crate::runner) async fn until_numbers_are_the_whole_reads(
        &self,
        session_ref: &str,
    ) -> usize {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            match self.numbers_against_the_whole_read(session_ref).await {
                Ok(compared) => return compared,
                Err(why) if tokio::time::Instant::now() >= deadline => {
                    panic!("the index's numbers aren't the whole read's: {why}")
                }
                Err(_) => tokio::time::sleep(std::time::Duration::from_millis(250)).await,
            }
        }
    }
}
