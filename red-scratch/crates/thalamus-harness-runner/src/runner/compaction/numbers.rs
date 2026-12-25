//! A check, in the shadow of every read of a session's entries, that the part numbers the
//! runner's index holds for each message (`runner::store::message_numbers`) are the ones
//! mapping gives it.
//!
//! The index's numbers are written as each message is taken in, from that message alone;
//! a read maps the session's window (or the whole session) and numbers every part in
//! order. A read before the window numbers its messages from the index's numbers
//! (`before`); this check shows them right on live sessions for every other read too: a
//! message whose stored numbers differ from the mapped ones is
//! logged once per module run while it stays in the session's window (`message numbers
//! differ`, with both pairs and no content)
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

#[cfg(test)]
mod bound_tests;

/// What the check remembers within a module run, by session: only for the messages of the
/// session's window, so it grows with the window, not with every message the session had
/// since the module started. A session's sets go once the watcher no longer lists it, as
/// when it expired and its cleanup finished (`Checks::forget`).
#[derive(Default)]
pub(crate) struct Checks {
    /// Each message and numbers the index was found to agree with, or already reported
    /// differing from, as a hash: such a message isn't read again while mapping gives it
    /// the same numbers.
    pub(in crate::runner) seen: std::sync::Mutex<HashMap<String, HashSet<u64>>>,
    /// The messages a difference was logged for, as a hash of their id.
    pub(in crate::runner) reported: std::sync::Mutex<HashMap<String, HashSet<u64>>>,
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
    pub fn seed_moved_tail_numbers(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        entries: &mut [Entry],
        window: Option<&crate::neutral::views::WindowBase>,
    ) -> Result<(), crate::runner::Refusal> {
        if !session.lineage.starts_with("lin_move_") {
            return Ok(());
        }
        let Some((seed, source_floor)) = self.store.read(session_ref, |tx| {
            crate::runner::harness_move::seed_with_floor(tx.tx, session_ref, &session.lineage)
        })?
        else {
            return Ok(());
        };
        let Some(at) = entries
            .iter()
            .position(|entry| entry.mid == seed.tail_mid && entry.ordinal == seed.tail_ordinal)
        else {
            return Ok(());
        };
        if let Some((low, high)) = seed.numbers {
            let actual = crate::neutral::numbered_parts(&entries[at]);
            let expected = high - low + 1;
            if actual != expected {
                let direction = if session.harness == crate::runner::host::CLAUDE_CODE {
                    "OpenCode 2 to Claude Code"
                } else {
                    "Claude Code to OpenCode 2"
                };
                return Err(super::unavailable(format!(
                    "{direction} move tail has {actual} numbered parts; source seed expects {expected}"
                )));
            }
            crate::neutral::number(low.saturating_sub(1), &mut entries[at..=at]);
        }
        let through_tail = if source_floor.is_some() {
            // The translation's checkpoint precedes the kept message. Later parts
            // start after that message, including when both are read in one window.
            seed.checkpoint_after_tail()
        } else {
            seed.tag_floor
        };
        let checkpoint = window.map_or(through_tail, |base| base.checkpoint.max(through_tail));
        crate::neutral::number(checkpoint, &mut entries[at + 1..]);
        Ok(())
    }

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
            let mut all = checks.seen.lock().unwrap_or_else(|p| p.into_inner());
            // A cut moves older messages out of the window for good: keep only the hashes
            // of the window being read, once more are kept than it has.
            if let Some(seen) = all.get_mut(session_ref) {
                if seen.len() > mapped.len() {
                    let window: HashSet<u64> = mapped.iter().map(|(.., key)| *key).collect();
                    seen.retain(|key| window.contains(key));
                }
            }
            let seen = all.get(session_ref);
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
                    let first = {
                        let mut all = checks.reported.lock().unwrap_or_else(|p| p.into_inner());
                        let reported = all.entry(session_ref.to_owned()).or_default();
                        if reported.len() > mapped.len() {
                            let window: HashSet<u64> =
                                mapped.iter().map(|(mid, ..)| hash_of(mid)).collect();
                            reported.retain(|mid| window.contains(mid));
                        }
                        reported.insert(hash_of(mid))
                    };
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
            let first = self
                .store
                .read(session_ref, |tx| tx.window_first(&session.lineage))
                .unwrap_or(1);
            if entries.first().is_some_and(|entry| entry.ordinal > first) {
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

#[cfg(any(test, feature = "test-seams"))]
impl Runner {
    /// Whether every message the whole session maps to an entry has a row in the index's
    /// numbers table holding the numbers that mapping gives it, and every other row is
    /// an entry the runner wrote itself, with no number. Answers how many messages were
    /// compared, or what differs. For the tests on real hosts, whose intake runs as the
    /// host hands messages over.
    pub async fn numbers_against_the_whole_read(&self, session_ref: &str) -> Result<usize, String> {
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
    pub async fn until_numbers_are_the_whole_reads(&self, session_ref: &str) -> usize {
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

    /// For the tests on real hosts: take the message halfway through the session as a
    /// window's cut, delete the part-number rows up to it, have the fill write them again
    /// from the messages' bodies, which it reads back from the host, and read the session
    /// below the cut `page` entries at a time, as a provider's read before that window is
    /// read ([`super::before`]). Answers how many entries below the cut were compared with
    /// the whole read's, byte for byte, or what differs.
    pub async fn pages_below_a_cut_are_the_whole_reads(
        &self,
        session_ref: &str,
        page: u64,
    ) -> Result<usize, String> {
        use cortexkit_role_compaction::read::{Detail, ReadRequest, Select};
        let session = self
            .session(session_ref)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("no session")?;
        let (rows, entries, _) = self
            .whole_transcript(session_ref, &session)
            .await
            .map_err(|refusal| format!("{refusal:?}"))?;
        if entries.len() < 4 {
            return Err(format!("{} entries", entries.len()));
        }
        let cut = entries[entries.len() / 2].clone();
        let base = crate::neutral::views::WindowBase {
            through: cut.mid.clone(),
            ordinal: cut.ordinal,
            checkpoint: entries
                .iter()
                .filter(|entry| entry.ordinal <= cut.ordinal)
                .filter_map(tagged)
                .map(|(_, high)| high)
                .max()
                .unwrap_or(0),
        };
        let window: Vec<Entry> = entries
            .iter()
            .filter(|entry| entry.ordinal > cut.ordinal)
            .cloned()
            .collect();
        let lineage = session.lineage.clone();
        let indexed = self
            .store
            .read(session_ref, |tx| tx.entry_ordinal(&lineage, &cut.mid))
            .map_err(|error| error.to_string())?
            .ok_or("the index doesn't hold the cut")?;
        let deleted = self
            .store
            .write(session_ref, |tx| tx.refill_numbers_through(indexed))
            .map_err(|error| error.to_string())?;
        if deleted == 0 {
            return Err("no row up to the cut was deleted".into());
        }
        self.fill_numbers_now(session_ref).await;
        self.numbers_against_the_whole_read(session_ref).await?;
        let beside = super::before::Window {
            entries: &window,
            rows: &rows,
            base: &base,
        };
        let mut compared = 0;
        let mut from = 0;
        while from < cut.ordinal {
            let select = Select::After {
                after_ordinal: Some(from),
                limit: Some(page),
            };
            let params = serde_json::to_value(ReadRequest::new(select, Detail::Full))
                .map_err(|error| error.to_string())?;
            let read = self
                .read_before_window(session_ref, &session, &params, &beside, true)
                .await
                .map_err(|not| format!("a page after {from}: {not:?}"))?;
            for entry in read.entries.iter().filter(|e| e.ordinal <= cut.ordinal) {
                let whole = entries
                    .iter()
                    .find(|whole| whole.ordinal == entry.ordinal)
                    .ok_or_else(|| format!("the whole read has no entry {}", entry.ordinal))?;
                let (read_bytes, whole_bytes) = (
                    serde_json::to_string(entry).map_err(|error| error.to_string())?,
                    serde_json::to_string(whole).map_err(|error| error.to_string())?,
                );
                if read_bytes != whole_bytes {
                    return Err(format!(
                        "entry {}: read {read_bytes}, whole {whole_bytes}",
                        entry.ordinal
                    ));
                }
                compared += 1;
            }
            from += page;
        }
        Ok(compared)
    }
}
