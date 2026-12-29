//! The background fill of each session's old part numbers.
//!
//! A read of a session's history below its compaction cut numbers each message it serves
//! from the row the runner's numbers table holds for it (`store::message_numbers`). The
//! table gets a row for each message taken in, and the session's window gets its rows
//! when a request first maps it. The messages below the cut that were taken in before
//! the table existed (or moved here from another host) have none, and this fill gives
//! them theirs, once per session: walking down from the oldest row of the run that
//! reaches the window, 64 messages a step, it reads those messages' bodies from the host
//! in runs of messages adjacent in the host's own order, counts each one's numbered parts as the intake does
//! ([`crate::runner::store::entry_codec::EntryCodec::numbered_parts`]), and writes their
//! rows in one short store write. What the walk does next, and how it checks its count
//! at the end, is the store's (`store::number_fill`), which also keeps where it got to,
//! so a restart resumes there.
//!
//! The host is read outside any store write, and outside the session's lock: a fill
//! never holds back the session's model steps.
//!
//! At most [`AT_ONCE`] sessions fill at a time, with a pause between two steps, so a
//! start with many sessions to fill doesn't load the host. A session a read waits for
//! goes first and runs without the pause; one its provider sets up or asks for a view
//! goes first too.

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, Weak};
use std::time::Duration;

use super::Runner;
use crate::runner::store::number_fill::{Counted, Next};
use crate::runner::store::number_unknown::Cause;

/// One session fills at a time. Measured on a real OpenCode 2 server with a second
/// agent taking turns on it while the fill ran: two fills at once lowered neither the
/// server's peak CPU nor that agent's slower turns (their 95th percentile). Nothing
/// waits for this background work, so it takes the gentler setting and longer overall.
const AT_ONCE: usize = 1;

/// The pause between two steps of a session no read waits for.
const PAUSE: Duration = Duration::from_millis(200);

/// How long the fill of old part numbers waits before it is tried again after a step
/// failed (its host unreadable, say).
const RETRY: Duration = Duration::from_secs(30);

/// The longest a provider's read waits for the fill to give the part numbers of the
/// messages it needs. A provider gives each call 30 seconds, so a read refused after
/// this still reaches it, as one to ask again.
pub(crate) const NUMBERS_WAIT: Duration = Duration::from_secs(20);

/// How urgently a session's fill is asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Priority {
    /// At the module's start, or once a session's window has rows: after the sessions
    /// already queued.
    Background,
    /// The session's provider is setting it up or asking for a view, and reads its
    /// history next: before the sessions queued in the background.
    Front,
    /// A read waits for the session's rows: first, and without the pause between steps.
    Waited,
}

/// The fill's queue and what it reports.
#[derive(Default)]
pub struct Fills {
    queue: Mutex<Queue>,
    /// Woken after each step of any session's fill, and at each fill's end.
    pub(crate) progress: tokio::sync::Notify,
    /// The sessions whose count failed its check, found in this run: logged and counted
    /// once each.
    unfillable: Mutex<HashSet<String>>,
    unfillable_count: AtomicU64,
    /// How many times a read found a row that doesn't fit its message.
    refilled: AtomicU64,
    /// [`NUMBERS_WAIT`], unless a test set it shorter.
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) wait: Mutex<Option<Duration>>,
    /// The sessions one of whose reads was refused because its fill hadn't given the
    /// part numbers it needed in time: when the fill completes, the session's provider
    /// gets one notice, so it reads again. Kept in memory only: after a restart the
    /// provider sets the session up and reads it again anyway.
    refused: Mutex<HashSet<String>>,
    /// For tests: how many more steps the fill may take (`None`: any number), and what
    /// it read.
    #[cfg(any(test, feature = "test-seams"))]
    pub gate: Gate,
}

#[derive(Default)]
struct Queue {
    /// Sessions asked for at [`Priority::Front`] or [`Priority::Waited`], oldest first.
    first: VecDeque<String>,
    /// Sessions asked for in the background, oldest first.
    later: VecDeque<String>,
    /// Sessions whose fill runs now.
    active: HashSet<String>,
    /// Sessions a read waits for: their steps go without the pause.
    hurried: HashSet<String>,
    /// Sessions asked for again while their fill ran: it runs once more after.
    again: HashSet<String>,
    /// How many workers run.
    workers: usize,
}

/// A test's hold on the fill.
#[cfg(any(test, feature = "test-seams"))]
#[derive(Default)]
pub struct Gate {
    pub(crate) steps: Mutex<Option<u64>>,
    pub(crate) changed: tokio::sync::Notify,
    /// The ordinals of the messages every step read, in order.
    pub read: Mutex<Vec<u64>>,
}

#[cfg(any(test, feature = "test-seams"))]
impl Gate {
    /// Let the fill take `steps` more steps, or any number with `None`.
    pub fn allow(&self, steps: Option<u64>) {
        *self.steps.lock().unwrap() = steps;
        self.changed.notify_waiters();
    }

    /// Wait until the fill may take a step, and count it.
    async fn pass(&self) {
        loop {
            let changed = self.changed.notified();
            {
                let mut steps = self.steps.lock().unwrap();
                match steps.as_mut() {
                    None => return,
                    Some(left) if *left > 0 => {
                        *left -= 1;
                        return;
                    }
                    Some(_) => {}
                }
            }
            changed.await;
        }
    }
}

impl Fills {
    fn queue(&self) -> std::sync::MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Queue `session_ref`'s fill at `priority`. Answers whether a worker is to start.
    fn ask(&self, session_ref: &str, priority: Priority) -> bool {
        let mut queue = self.queue();
        if priority == Priority::Waited {
            queue.hurried.insert(session_ref.to_owned());
        }
        if queue.active.contains(session_ref) {
            queue.again.insert(session_ref.to_owned());
            return false;
        }
        let queued_first = queue.first.iter().any(|queued| queued == session_ref);
        match priority {
            Priority::Background => {
                if !queued_first && !queue.later.iter().any(|queued| queued == session_ref) {
                    queue.later.push_back(session_ref.to_owned());
                }
            }
            Priority::Front | Priority::Waited => {
                queue.later.retain(|queued| queued != session_ref);
                if !queued_first {
                    queue.first.push_back(session_ref.to_owned());
                }
            }
        }
        if queue.workers < AT_ONCE {
            queue.workers += 1;
            return true;
        }
        false
    }

    /// The next session to fill, made active; `None` ends the calling worker.
    fn take(&self) -> Option<String> {
        let mut queue = self.queue();
        let next = queue.first.pop_front().or_else(|| queue.later.pop_front());
        match next {
            Some(session_ref) => {
                queue.active.insert(session_ref.clone());
                Some(session_ref)
            }
            None => {
                queue.workers -= 1;
                None
            }
        }
    }

    /// A worker that was to start didn't.
    fn not_started(&self) {
        self.queue().workers -= 1;
    }

    /// Whether `session_ref`'s steps go without the pause.
    fn hurried(&self, session_ref: &str) -> bool {
        self.queue().hurried.contains(session_ref)
    }

    /// Whether a session asked for first waits for a worker.
    fn first_waiting(&self) -> bool {
        !self.queue().first.is_empty()
    }

    /// `session_ref`'s fill stopped. With `yielded`, it gave way to a session asked for
    /// first and goes back to the front of the background queue; otherwise it ran once
    /// more if it was asked for again meanwhile.
    fn stopped(&self, session_ref: &str, yielded: bool) {
        let mut queue = self.queue();
        queue.active.remove(session_ref);
        let again = queue.again.remove(session_ref);
        if yielded {
            queue.later.push_front(session_ref.to_owned());
        } else {
            queue.hurried.remove(session_ref);
            if again {
                queue.later.push_back(session_ref.to_owned());
            }
        }
    }

    /// Whether `session_ref`'s fill is queued or runs.
    pub(crate) fn busy(&self, session_ref: &str) -> bool {
        let queue = self.queue();
        queue.active.contains(session_ref)
            || queue.first.iter().any(|queued| queued == session_ref)
            || queue.later.iter().any(|queued| queued == session_ref)
    }

    /// How many sessions this run found whose count failed its check.
    pub(crate) fn unfillable(&self) -> u64 {
        self.unfillable_count.load(Ordering::Relaxed)
    }

    /// How many rows reads found not fitting their messages in this run.
    pub(crate) fn refilled(&self) -> u64 {
        self.refilled.load(Ordering::Relaxed)
    }

    pub(crate) fn count_refilled(&self) {
        self.refilled.fetch_add(1, Ordering::Relaxed);
    }

    /// The longest a read waits for the fill ([`NUMBERS_WAIT`]).
    pub(crate) fn wait_bound(&self) -> Duration {
        #[cfg(any(test, feature = "test-seams"))]
        if let Some(wait) = *self.wait.lock().unwrap() {
            return wait;
        }
        NUMBERS_WAIT
    }
}

/// What one step of a session's fill came to.
enum Step {
    /// More to do.
    More,
    /// Every message has its row, and the count checked out.
    Filled,
    /// Nothing more for now: the session can't be filled yet, or never.
    Stopped,
}

impl Runner {
    /// Queue the fill of every session that may have old history to fill: what a start
    /// does. Nothing waits for it.
    pub(crate) fn start_number_fill(&self) {
        match self.store.number_fill_sessions() {
            Ok(sessions) => {
                if !sessions.is_empty() {
                    tracing::info!(target: "compaction", sessions = sessions.len(),
                        "sessions whose old part numbers may need filling");
                }
                for session_ref in sessions {
                    self.queue_number_fill(&session_ref, Priority::Background);
                }
            }
            Err(error) => {
                tracing::warn!(target: "compaction", %error,
                    "the sessions whose old part numbers need filling couldn't be listed; the next start tries again");
            }
        }
    }

    /// Queue `session_ref`'s fill at `priority`, starting a worker when fewer than
    /// [`AT_ONCE`] run.
    pub fn queue_number_fill(&self, session_ref: &str, priority: Priority) {
        if !self.number_fill.ask(session_ref, priority) {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            self.number_fill.not_started();
            return;
        };
        let runner = self.self_ref.clone();
        runtime.spawn(fill_worker(runner));
    }

    /// Move `session_ref`'s fill to the front of the queue, unless the session has no cut
    /// (its window is its whole history, nothing older to fill) or its old part numbers
    /// are filled already (or can't be): its provider is about to read its history.
    pub(crate) fn number_fill_first(&self, session_ref: &str) {
        let cut = self
            .compaction()
            .and_then(|compaction| compaction.sessions.window_base(session_ref).ok())
            .flatten()
            .is_some();
        if !cut {
            return;
        }
        // A stored state that names a line the session has left says nothing about its
        // current one.
        let lineage = match self.session(session_ref) {
            Ok(Some(session)) => session.lineage,
            _ => return,
        };
        let settled = self
            .store
            .read(session_ref, |tx| tx.number_fill_state())
            .ok()
            .flatten()
            .filter(|state| state.lineage == lineage)
            .is_some_and(|state| state.filled || state.unfillable.is_some());
        if !settled {
            self.queue_number_fill(session_ref, Priority::Front);
        }
    }

    /// Fill `session_ref` step by step until it is filled or can't be for now.
    async fn fill_session(&self, session_ref: &str) {
        let mut yielded = false;
        loop {
            #[cfg(any(test, feature = "test-seams"))]
            self.number_fill.gate.pass().await;
            let step = self.number_fill_step(session_ref).await;
            self.number_fill.progress.notify_waiters();
            match step {
                Ok(Step::More) => {}
                Ok(Step::Filled) => {
                    self.number_fill_ended(session_ref);
                    break;
                }
                Ok(Step::Stopped) => break,
                // A move may have frozen the chat during the host read. It can
                // stay frozen here for good. A later read can request a new fill.
                Err(_) if self.store.cuts.gate.check(session_ref).is_err() => break,
                Err(error) => {
                    tracing::warn!(target: "compaction", session = session_ref, %error,
                        retry_in_ms = RETRY.as_millis() as u64,
                        "a step of the fill of old part numbers failed; it is tried again");
                    let runner = self.self_ref.clone();
                    let session_ref = session_ref.to_owned();
                    tokio::spawn(async move {
                        tokio::time::sleep(RETRY).await;
                        if let Some(runner) = runner.upgrade() {
                            runner.queue_number_fill(&session_ref, Priority::Background);
                        }
                    });
                    break;
                }
            }
            if !self.number_fill.hurried(session_ref) {
                if self.number_fill.first_waiting() {
                    yielded = true;
                    break;
                }
                tokio::time::sleep(PAUSE).await;
            }
        }
        self.number_fill.stopped(session_ref, yielded);
        self.number_fill.progress.notify_waiters();
    }

    /// `session_ref`'s fill completed: a provider refused a read of the session while it
    /// ran is told, once, with a notice that it can read again.
    fn number_fill_ended(&self, session_ref: &str) {
        tracing::debug!(target: "compaction", session = session_ref,
            "every message below the session's cut has its part numbers");
        let refused = self
            .number_fill
            .refused
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
        if !refused {
            return;
        }
        let (Some(runner), Some(compaction)) = (self.self_ref.upgrade(), self.compaction()) else {
            return;
        };
        tracing::info!(target: "compaction", session = session_ref,
            "the session's old part numbers are filled after a read was refused for them; its provider is told to read again");
        compaction.sessions.wake(session_ref);
        runner.compaction_wrote(session_ref);
    }

    /// A read of `session_ref` was refused because its fill hadn't given the part numbers
    /// it needs in time: the session's provider is told when the fill completes
    /// ([`Self::number_fill_ended`]).
    pub(crate) fn number_fill_refused(&self, session_ref: &str) {
        self.number_fill
            .refused
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session_ref.to_owned());
        // A fill that completed just after the read gave up has no completion to come.
        if !self.number_fill.busy(session_ref) {
            self.queue_number_fill(session_ref, Priority::Background);
        }
    }

    /// One step of `session_ref`'s fill: plan it in the store, read and count what it
    /// names, and store the rows.
    async fn number_fill_step(&self, session_ref: &str) -> Result<Step, String> {
        if self.store.cuts.gate.check(session_ref).is_err() {
            return Ok(Step::Stopped);
        }
        let Some(session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(Step::Stopped);
        };
        let views = self
            .compaction()
            .map(|compaction| compaction.sessions.views(session_ref))
            .transpose()?;
        let moved = views.as_ref().and_then(|views| views.moved.as_ref());
        let tag_floor = views.as_ref().and_then(|views| views.import_tag_floor);
        let lineage = session.lineage.clone();
        let next = self
            .store
            .write(session_ref, |tx| {
                let cut = moved.map(|moved| (moved.through.as_str(), moved.checkpoint));
                match tag_floor {
                    Some(floor) => tx.number_fill_next_from(&lineage, cut, floor),
                    None => tx.number_fill_next(&lineage, cut),
                }
            })
            .map_err(|error| error.to_string())?;
        match next {
            Next::Idle => Ok(Step::Stopped),
            Next::Again => Ok(Step::More),
            Next::Filled => Ok(Step::Filled),
            // The history below the window has unknown numbers now; the fill goes on with
            // a moved session's moved history, if it has one.
            Next::Unfillable { found, expected } => {
                self.report_unfillable(session_ref, found, expected, Cause::CountMissed);
                Ok(Step::More)
            }
            Next::Down {
                from,
                through,
                anchor,
                bottom,
                expected,
            } => {
                let counts = match self.fill_counts(session_ref, &session, from, through).await {
                    Err(error) if unreadable(&error) => {
                        self.store
                            .write(session_ref, |tx| {
                                tx.mark_numbers_unfillable(
                                    &lineage,
                                    bottom,
                                    0,
                                    expected,
                                    Cause::Unreadable,
                                    None,
                                )
                            })
                            .map_err(|error| error.to_string())?;
                        self.report_unreadable(session_ref, &error);
                        return Ok(Step::More);
                    }
                    counts => counts?,
                };
                // The step's newest message holding a numbered part: the one a view must
                // cut through if the count misses before any row below the window is
                // written.
                let newest_numbered = counts
                    .iter()
                    .rev()
                    .find(|(_, _, count)| *count > 0)
                    .map(|(_, mid, _)| mid.clone());
                // Down from the numbered row above: each message ends one below the lowest
                // number of the numbered message after it.
                let mut below = anchor.1;
                let mut counted: Vec<Counted> = Vec::with_capacity(counts.len());
                for (ordinal, mid, count) in counts.into_iter().rev() {
                    let numbers = match count {
                        0 => None,
                        count if below.saturating_sub(count) <= tag_floor.unwrap_or(0) => {
                            // The count runs past the session's floor before the walk's end.
                            let found = below as i64 - count as i64;
                            self.store
                                .write(session_ref, |tx| {
                                    tx.mark_numbers_unfillable(
                                        &lineage,
                                        bottom,
                                        found,
                                        expected,
                                        Cause::CountMissed,
                                        newest_numbered.as_deref(),
                                    )
                                })
                                .map_err(|error| error.to_string())?;
                            self.report_unfillable(
                                session_ref,
                                found,
                                expected,
                                Cause::CountMissed,
                            );
                            return Ok(Step::More);
                        }
                        count => Some((below - count, below - 1)),
                    };
                    if let Some((low, _)) = numbers {
                        below = low;
                    }
                    counted.push((ordinal, mid, numbers));
                }
                counted.reverse();
                self.store
                    .write(session_ref, |tx| {
                        tx.put_numbers_down(&lineage, anchor, &counted)
                    })
                    .map_err(|error| error.to_string())?;
                Ok(Step::More)
            }
            Next::Up {
                from,
                through,
                after,
            } => {
                let counts = match self.fill_counts(session_ref, &session, from, through).await {
                    Err(error) if unreadable(&error) => {
                        if let Some(moved) = moved {
                            self.store
                                .write(session_ref, |tx| {
                                    tx.mark_moved_unknown(
                                        &lineage,
                                        &moved.through,
                                        moved.checkpoint,
                                    )
                                })
                                .map_err(|error| error.to_string())?;
                        }
                        self.report_unreadable(session_ref, &error);
                        return Ok(Step::More);
                    }
                    counts => counts?,
                };
                let mut high = after;
                let counted: Vec<Counted> = counts
                    .into_iter()
                    .map(|(ordinal, mid, count)| {
                        let numbers = (count > 0).then(|| (high + 1, high + count));
                        high += count;
                        (ordinal, mid, numbers)
                    })
                    .collect();
                self.store
                    .write(session_ref, |tx| {
                        tx.put_numbers_up(&lineage, after, &counted)
                    })
                    .map_err(|error| error.to_string())?;
                Ok(Step::More)
            }
        }
    }

    /// Each message at ordinals `from..=through` of the session's line, with how many of
    /// its parts take a number: counted from its body, read back from the host, as the
    /// intake counts it. An entry the runner wrote itself numbers none.
    async fn fill_counts(
        &self,
        session_ref: &str,
        session: &crate::runner::SessionRecord,
        from: u64,
        through: u64,
    ) -> Result<Vec<(u64, String, u64)>, String> {
        let lineage = session.lineage.clone();
        let codec = crate::runner::store::entry_codec::for_session(session)
            .map_err(|error| error.to_string())?;
        let entries = self
            .store
            .number_fill_entries_later(session_ref, &lineage, from, through)
            .await
            .map_err(|error| error.to_string())?;
        if entries.len() as u64 != through - from + 1
            || entries
                .iter()
                .zip(from..)
                .any(|(entry, ordinal)| entry.ordinal != ordinal)
        {
            return Err("the runner's index misses a message the fill counts".into());
        }
        // A live codec count can include parts that the import list did not number.
        // The walk's floor check must use the installed counts before it writes a row.
        let imported = if self.store.has_import(session_ref) {
            self.store
                .read(session_ref, |tx| {
                    crate::runner::import::store::fill_ranges(
                        tx.tx,
                        session_ref,
                        &lineage,
                        from,
                        through,
                    )
                })
                .map_err(|error| error.to_string())?
        } else {
            Default::default()
        };
        #[cfg(any(test, feature = "test-seams"))]
        self.number_fill
            .gate
            .read
            .lock()
            .unwrap()
            .extend(entries.iter().map(|entry| entry.ordinal));
        let mut counts = Vec::with_capacity(entries.len());
        let known = if let Some(compaction) = self
            .compaction()
            .filter(|_| session.harness == crate::runner::host::OPENCODE2)
        {
            let mids: Vec<_> = entries
                .iter()
                .filter(|entry| entry.role == "assistant")
                .map(|entry| entry.mid.as_str())
                .collect();
            crate::neutral::Known {
                omitted: compaction.sessions.recorded_omissions(session_ref, &mids)?,
                ..Default::default()
            }
        } else {
            crate::neutral::Known::default()
        };
        for entry in entries {
            let count = if let Some(range) = imported.get(&entry.mid) {
                range.map_or(0, |(low, high)| high - low + 1)
            } else if entry.origin == "host" {
                let value: serde_json::Value = serde_json::from_str(&entry.raw)
                    .map_err(|_| "a message the fill counts isn't JSON".to_owned())?;
                let count = if known.omitted.contains_key(&entry.mid) {
                    crate::runner::store::entry_codec::opencode2::count_numbered_parts(
                        &value, &known,
                    )
                } else {
                    codec.numbered_parts(&value, &entry.mid, entry.written_at)
                };
                count.ok_or_else(|| {
                    format!("message {} can't be mapped to count its parts", entry.mid)
                })?
            } else {
                0
            };
            counts.push((entry.ordinal, entry.mid, count));
        }
        Ok(counts)
    }

    /// Log and count, once per session and run, a session whose history below its window
    /// was found to have unknown numbers.
    fn report_unfillable(&self, session_ref: &str, found: i64, expected: u64, cause: Cause) {
        let first = self
            .number_fill
            .unfillable
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session_ref.to_owned());
        if first {
            self.number_fill
                .unfillable_count
                .fetch_add(1, Ordering::Relaxed);
            tracing::warn!(target: "compaction", session = session_ref, found, expected,
                cause = cause.label(),
                "numbers_unfillable: counting the session's old messages down from its window doesn't give its first numbered part the number it must take; that history is served with its numbers unknown");
        }
    }

    /// Log and count, once per session and run, a session one of whose old messages
    /// changed in its host's store since it was taken in: it can't be counted, so the
    /// stretch holding it has unknown numbers.
    fn report_unreadable(&self, session_ref: &str, error: &str) {
        let first = self
            .number_fill
            .unfillable
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session_ref.to_owned());
        if first {
            self.number_fill
                .unfillable_count
                .fetch_add(1, Ordering::Relaxed);
            tracing::warn!(target: "compaction", session = session_ref, %error,
                cause = Cause::Unreadable.label(),
                "numbers_unfillable: a message below the session's window changed in its host's store since it was taken in, so it can't be counted; the history holding it is served with its numbers unknown");
        }
    }
}

/// Whether a step's read failed on a message its host no longer stores as it was taken
/// in. Reading it again gives the same body, so trying again can't help.
fn unreadable(error: &str) -> bool {
    error.starts_with(cortexkit_role_llm_runner::errors::SERVED_BYTES_CHANGED)
}

/// One of the fill's workers: fill the sessions queued, one after another, until none is
/// left.
async fn fill_worker(runner: Weak<Runner>) {
    loop {
        let Some(live) = runner.upgrade() else {
            return;
        };
        let Some(session_ref) = live.number_fill.take() else {
            return;
        };
        live.fill_session(&session_ref).await;
    }
}

#[cfg(any(test, feature = "test-seams"))]
impl Runner {
    /// Wait, at most 30 seconds, until `session_ref`'s fill is neither queued nor runs.
    pub async fn until_number_fill_idle(&self, session_ref: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let progress = self.number_fill.progress.notified();
            if !self.number_fill.busy(session_ref) {
                return;
            }
            if tokio::time::timeout_at(deadline, progress).await.is_err() {
                panic!("the fill of {session_ref}'s old part numbers didn't stop");
            }
        }
    }

    /// Fill `session_ref`'s old part numbers now, as a read waiting for them asks, and
    /// wait until the fill stops.
    pub async fn fill_numbers_now(&self, session_ref: &str) {
        self.queue_number_fill(session_ref, Priority::Waited);
        self.until_number_fill_idle(session_ref).await;
    }

    /// The fill's queue and hold, for tests.
    pub fn number_fills(&self) -> &Fills {
        &self.number_fill
    }
}

#[cfg(test)]
mod queue_tests {
    use super::*;

    #[tokio::test]
    async fn a_move_stops_numbering_until_the_chat_is_writable_again() {
        use crate::runner::compaction::rig::{Rig, Shape};
        let shape = Shape::Opencode2;
        let rig = Rig::new(shape, shape.turns(0, 3, 1, 100)).await;
        let key = rig.key.as_str();
        let held = rig
            .runner
            .store
            .cuts
            .gate
            .reserve("moving", &[key])
            .ok()
            .unwrap();
        assert!(matches!(
            rig.runner.number_fill_step(key).await,
            Ok(Step::Stopped)
        ));
        drop(held);
        rig.runner.number_fill_step(key).await.unwrap();
    }

    #[test]
    fn number_fill_starts_only_one_background_worker() {
        let fills = Fills::default();
        assert!(fills.ask("first", Priority::Background));
        assert!(!fills.ask("second", Priority::Background));
        assert_eq!(fills.take().as_deref(), Some("first"));
        fills.stopped("first", false);
        assert_eq!(fills.take().as_deref(), Some("second"));
        fills.stopped("second", false);
        assert_eq!(fills.take(), None);
        assert_eq!(fills.queue().workers, 0);
    }
}
