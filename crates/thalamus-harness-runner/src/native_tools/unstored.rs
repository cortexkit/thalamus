//! Late results that cannot be stored yet: their `post_tool` hooks have not seen them,
//! or a legacy call's scope is not confirmed.
//!
//! The provider keeps an entry until this module acknowledges it, and gives it again to a
//! module that starts anew from the stored cursor. So such an entry stays in memory only, and
//! the stored cursor and the acknowledgement stop before the first page that holds one. The
//! feed itself is read on from a cursor in memory, so the results of other calls don't wait.
//! Once the entry's call is settled, the stored cursor catches up.
//!
//! A provider lets go of an entry that isn't acknowledged for a day, or when it keeps too
//! many. It then answers `expired` in its place, and the call ends `outcome_unknown`.
use super::*;
use std::collections::VecDeque;
use thalamus_harness::ledger::LateCall;

/// The most bytes of results kept in memory for one provider. Reading its feed stops there
/// until one of them is settled; nothing is dropped for its size.
#[cfg(not(test))]
const KEPT_BYTES: usize = 64 * 1024 * 1024;
#[cfg(test)]
const KEPT_BYTES: usize = 256 * 1024;

/// Whether this store waits for a result from provider `?1`: of a call that it sent, of one that
/// was handed back, or of a person's command.
pub(super) const WAITS: &str = "SELECT
    EXISTS(SELECT 1 FROM harness_runner_tool_call WHERE provider=?1 AND state IN ('dispatched','held'))
    OR EXISTS(SELECT 1 FROM harness_runner_yielded_call WHERE provider=?1 AND noticed_at IS NULL)
    OR EXISTS(SELECT 1 FROM harness_runner_user_command WHERE json_extract(record,'$.provider')=?1
          AND json_extract(record,'$.forwarded') AND terminal_ms IS NULL)";

/// How long an entry is kept that no record says anyone waits for: as long as a call that
/// ended without an answer waits for a late one ([`super::call_yield`]).
const UNSURE_KEPT: Duration = Duration::from_secs(300);

struct Entry {
    event: String,
    call_key: String,
    json: String,
    read_at: tokio::time::Instant,
    scope_pinned: bool,
}

pub(super) struct Incoming {
    event: String,
    pub(super) call_key: String,
    json: String,
    scope_pinned: bool,
}

impl Incoming {
    pub(super) fn new(event: String, call_key: String, json: String, scope_pinned: bool) -> Self {
        Self {
            event,
            call_key,
            json,
            scope_pinned,
        }
    }
}

/// A page of the feed that can't be acknowledged yet, or that follows one.
struct Page {
    /// The cursor after the page.
    end: String,
    /// The events on it that are still in memory.
    left: HashSet<String>,
}

#[derive(Default)]
pub(super) struct Unstored {
    entries: Vec<Entry>,
    pages: VecDeque<Page>,
    /// Where the feed was last read, while that is past the stored cursor.
    read: Option<String>,
}

impl Unstored {
    fn full(&self) -> bool {
        self.entries
            .iter()
            .map(|entry| entry.json.len())
            .sum::<usize>()
            >= KEPT_BYTES
    }

    fn of(&self, call_key: &str) -> impl Iterator<Item = String> + '_ {
        let call_key = call_key.to_owned();
        let entries = self.entries.iter();
        entries
            .filter(move |entry| entry.call_key == call_key)
            .map(|entry| entry.json.clone())
    }

    /// Keep `held`, the entries of a page ending at `end` that may not be stored.
    fn keep(&mut self, held: Vec<Incoming>, end: String) {
        let left: HashSet<_> = held.iter().map(|entry| entry.event.clone()).collect();
        for Incoming {
            event,
            call_key,
            json,
            scope_pinned,
        } in held
        {
            // A provider that started over gives an entry again.
            if let Some(entry) = self.entries.iter_mut().find(|entry| entry.event == event) {
                entry.scope_pinned |= scope_pinned;
            } else {
                self.entries.push(Entry {
                    event,
                    call_key,
                    json,
                    read_at: tokio::time::Instant::now(),
                    scope_pinned,
                });
            }
        }
        self.read = Some(end.clone());
        if left.is_empty() {
            // A run of fully stored pages behind one pinned page needs only its last cursor.
            if let Some(last) = self.pages.back_mut() {
                last.end = end;
                return;
            }
        }
        self.pages.push_back(Page { end, left });
    }

    /// Drop the entries that `wanted` doesn't name. Answers the cursor that the store can
    /// move to, when the first pages hold none any more.
    fn settle(&mut self, wanted: impl Fn(&Entry) -> bool) -> Option<String> {
        self.entries.retain(wanted);
        let mut through = None;
        while let Some(page) = self.pages.front_mut() {
            page.left
                .retain(|event| self.entries.iter().any(|entry| entry.event == *event));
            if !page.left.is_empty() {
                break;
            }
            through = self.pages.pop_front().map(|page| page.end);
        }
        if self.pages.is_empty() {
            self.read = None;
        }
        through
    }

    /// The provider's feed started over: no cursor from before means anything any more.
    pub(super) fn start_over(&mut self) {
        self.pages.clear();
        self.read = None;
    }
}

/// Where to read the feed next, or `None` for the stored cursor.
pub(super) fn read_from(health: &StreamHealth) -> Option<String> {
    health.unstored().read.clone()
}

/// The entries in memory for call `call_key`, as the provider wrote them.
pub(super) fn entries_of(health: &StreamHealth, call_key: &str) -> Vec<String> {
    health.unstored().of(call_key).collect()
}

/// Drop what nobody waits for any more, move the stored cursor as far as that allows, and
/// answer whether the feed may be read on. `waiting` says whether someone in this module
/// waits for a call's entries.
pub(super) fn catch_up(
    ledger: &SharedLedger,
    provider: &str,
    health: &StreamHealth,
    waiting: impl Fn(&str) -> bool,
) -> Result<bool, LateReadError> {
    let mut unstored = health.unstored();
    if unstored.pages.is_empty() && unstored.entries.is_empty() {
        return Ok(true);
    }
    let mut ledger = ledger.lock().map_err(|_| Outcome::Cancelled)?;
    let mut drop_events = HashSet::new();
    let mut store = Vec::new();
    for entry in &unstored.entries {
        if waiting(&entry.call_key) {
            continue;
        }
        if entry.scope_pinned {
            let still_waiting = ledger.agent_data_store().with_read(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM harness_runner_tool_call
                         WHERE provider=?1 AND provider_key=?2 AND state IN ('dispatched','held'))
                         OR EXISTS(SELECT 1 FROM harness_runner_yielded_call
                         WHERE provider=?1 AND provider_key=?2 AND noticed_at IS NULL)",
                    rusqlite::params![provider, entry.call_key],
                    |row| row.get::<_, bool>(0),
                )
            });
            if !matches!(still_waiting, Ok(false)) {
                continue;
            }
        }
        let call = if entry.scope_pinned && !has_payload(&entry.json) {
            Ok(LateCall::Stored)
        } else {
            ledger.late_call(provider, &entry.call_key)
        };
        if !match call {
            Ok(LateCall::Awaited) | Err(_) => true,
            Ok(LateCall::Unsure) => entry.read_at.elapsed() < UNSURE_KEPT,
            Ok(LateCall::Stored) => {
                if entry.scope_pinned {
                    store.push((
                        entry.event.clone(),
                        entry.call_key.clone(),
                        entry.json.clone(),
                    ));
                }
                false
            }
            Ok(LateCall::Answered) => false,
        } {
            drop_events.insert(entry.event.clone());
        }
    }
    if !store.is_empty() {
        ledger
            .store_late_entries(provider, &store, crate::now().0)
            .map_err(|_| Outcome::Cancelled)?;
    }
    let through = unstored.settle(|entry| !drop_events.contains(&entry.event));
    if let Some(through) = through {
        ledger
            .store_late_page(provider, &[], &through, crate::now().0)
            .map_err(|_| Outcome::Cancelled)?;
        health.set_ack(serde_json::from_str(&through).ok());
    }
    Ok(!unstored.full())
}

fn has_payload(entry: &str) -> bool {
    serde_json::from_str::<Value>(entry).is_ok_and(|entry| !entry["result"].is_null())
}

/// Whether this store holds the call that a provider's key names. It runs for every result that
/// nobody waits for, while the ledger is held.
const OF_THIS_STORE: &str = "SELECT
    EXISTS(SELECT 1 FROM harness_runner_tool_call WHERE provider=?1 AND provider_key=?2)
    OR EXISTS(SELECT 1 FROM harness_runner_yielded_call WHERE provider=?1 AND provider_key=?2)
    OR EXISTS(SELECT 1 FROM harness_runner_user_command WHERE call_key=?2
          AND json_extract(record,'$.provider')=?1 AND json_extract(record,'$.forwarded'))";

/// Take in a page that ends at `end`: entries that may be stored are, with the cursor after
/// them unless an entry not yet settled comes before it. Answers whether the stored cursor
/// moved there.
pub(super) fn take_in(
    ledger: &SharedLedger,
    provider: &str,
    health: &StreamHealth,
    entries: Vec<Incoming>,
    end: &str,
    waiting: impl Fn(&str) -> bool,
) -> Result<bool, LateReadError> {
    let mut unstored = health.unstored();
    let mut ledger = ledger.lock().map_err(|_| Outcome::Cancelled)?;
    let (mut stored, mut held) = (Vec::new(), Vec::new());
    for entry in entries {
        if health.local_dispatches_only && !waiting(&entry.call_key) {
            // The provider reads us as one module. A call in the other store is not one
            // of ours, even if the provider delivers it on a route opened by this runner.
            let local = ledger
                .agent_data_store()
                .with_read(|conn| {
                    conn.prepare_cached(OF_THIS_STORE)?
                        .query_row(rusqlite::params![provider, entry.call_key], |row| {
                            row.get::<_, bool>(0)
                        })
                })
                .map_err(|_| Outcome::Cancelled)?;
            if !local {
                continue;
            }
        }
        if entry.scope_pinned {
            held.push(entry);
            continue;
        }
        // Only a result holds a tool's text. An entry that says the call never ran, or that
        // its result is gone, is stored like any other.
        let call = if has_payload(&entry.json) {
            ledger.late_call(provider, &entry.call_key)
        } else {
            Ok(LateCall::Stored)
        };
        match call.map_err(|_| Outcome::Cancelled)? {
            LateCall::Stored => stored.push((entry.event, entry.call_key, entry.json)),
            // The copy of a result that was answered directly, which its hooks have seen.
            LateCall::Answered if !waiting(&entry.call_key) => {}
            _ => held.push(entry),
        }
    }
    let now = crate::now().0;
    if held.is_empty() && unstored.pages.is_empty() {
        ledger
            .store_late_page(provider, &stored, end, now)
            .map_err(|_| Outcome::Cancelled)?;
        return Ok(true);
    }
    ledger
        .store_late_entries(provider, &stored, now)
        .map_err(|_| Outcome::Cancelled)?;
    unstored.keep(held, end.to_owned());
    Ok(false)
}

/// The outcome of one of `provider`'s calls was committed: let its entries go, and
/// acknowledge what waited behind them.
pub(crate) fn release_late(ledger: &SharedLedger, provider: &str) {
    settle(ledger, provider, None);
}

/// Drop `provider`'s stored entries for `call_key`, and those in memory, once its call or
/// notice has taken its result.
pub(crate) fn forget_late(ledger: &SharedLedger, provider: &str, call_key: &str) {
    if let Ok(mut ledger) = ledger.lock() {
        let _ = ledger.forget_late(provider, call_key);
    }
    settle(ledger, provider, Some(call_key));
}

fn settle(ledger: &SharedLedger, provider: &str, taken: Option<&str>) {
    let feed = late_feed(ledger, provider);
    let was_full = {
        let mut unstored = feed.stream.unstored();
        if unstored.pages.is_empty() && unstored.entries.is_empty() {
            return;
        }
        let was_full = unstored.full();
        if let Some(taken) = taken {
            unstored.entries.retain(|entry| entry.call_key != taken);
        }
        was_full
    };
    let on = catch_up(ledger, provider, &feed.stream, |key| feed.waits_for(key)).unwrap_or(false);
    let mut state = feed.state();
    if was_full && on {
        feed.ask(&mut state);
    }
    drop(state);
    // The poller works out anew when it is due: an acknowledgement may be waiting.
    feed.kick.notify_waiters();
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[tokio::test]
async fn a_late_result_finds_its_call_without_reading_the_others() {
    let fixture = crate::runner::stand_in::fixture();
    let read = |conn: &rusqlite::Connection| {
        conn.prepare(&format!("EXPLAIN QUERY PLAN {OF_THIS_STORE}"))?
            .query_map(["provider", "key"], |row| row.get(3))?
            .collect::<rusqlite::Result<Vec<String>>>()
    };
    let plan = fixture.store.with_read(read).unwrap();
    let searches = plan.iter().filter(|line| line.starts_with("SEARCH"));
    assert_eq!(searches.count(), 3, "{plan:?}");
    assert!(
        !plan.iter().any(|line| line.contains("SCAN harness")),
        "{plan:?}"
    );
}
