//! A provider's read before a session's window that was refused because the runner's
//! store or the session's host couldn't be read just now ([`super::READ_FAILED`]), tried
//! again in the background until it can be answered, when the session's provider gets
//! one notice telling it to read again.
//!
//! The compaction contract owes a provider refused `transient` one notice once the runner
//! can answer the session's reads (its W1.3). A host that was down may come back long
//! after any read the provider would make by itself, and an idle session writes nothing
//! that would send a notice, so the runner tries the same read itself: first after the
//! refusal's own `retry_after_ms`, then after a wait that doubles up to [`MOST`], with no
//! limit on attempts. Each attempt is the read that was refused, never a wider one, and
//! like every read before the window it holds no session lock while it reads the host.
//!
//! Kept in memory only, one waiting read per session (a later refusal replaces it): after
//! a restart the provider sets the session up and reads it again by itself. A waiting
//! read is dropped once the session writes (the notice that sends tells the provider
//! anyway), once the provider reads the session successfully, once the session is gone,
//! and when the module stops. At most [`AT_ONCE`] attempts run at a time across the
//! module, so a shared host coming back after an outage isn't met with every waiting
//! session's read at once.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, Weak};
use std::time::Duration;

use serde_json::{json, Value};

use super::{before, Read, Runner};

/// How many attempts run at once across the module.
const AT_ONCE: usize = 2;

/// The longest wait between two attempts.
const MOST: Duration = Duration::from_secs(300);

/// The waiting reads, and what the module's health reports of refused reads.
pub(crate) struct ReadRetries {
    /// Per session: the read waiting to be tried again, and the attempt series it
    /// belongs to. A later refusal starts a new series, which ends the earlier one.
    waiting: Mutex<HashMap<String, (Value, u64)>>,
    series: AtomicU64,
    slots: tokio::sync::Semaphore,
    /// How many reads before a window this run refused, by the cause logged.
    causes: Mutex<BTreeMap<String, u64>>,
    /// The sessions with a read refused because the index and the host disagree.
    mismatched: Mutex<HashSet<String>>,
    /// The first wait, shorter in tests.
    first: Mutex<Duration>,
    /// For tests: how many attempts ran.
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) attempts: AtomicU64,
}

impl Default for ReadRetries {
    fn default() -> Self {
        Self {
            waiting: Mutex::default(),
            series: AtomicU64::new(0),
            slots: tokio::sync::Semaphore::new(AT_ONCE),
            causes: Mutex::default(),
            mismatched: Mutex::default(),
            first: Mutex::new(Duration::from_millis(super::READ_FAILED_RETRY_MS)),
            #[cfg(any(test, feature = "test-seams"))]
            attempts: AtomicU64::new(0),
        }
    }
}

impl ReadRetries {
    fn waiting(&self) -> std::sync::MutexGuard<'_, HashMap<String, (Value, u64)>> {
        self.waiting.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Whether series `series` is still the one waiting for `session_ref`, and its read.
    fn current(&self, session_ref: &str, series: u64) -> Option<Value> {
        self.waiting()
            .get(session_ref)
            .filter(|(_, waiting)| *waiting == series)
            .map(|(params, _)| params.clone())
    }

    /// End series `series` of `session_ref`, if it is still the waiting one.
    fn end(&self, session_ref: &str, series: u64) -> bool {
        let mut waiting = self.waiting();
        if waiting
            .get(session_ref)
            .is_some_and(|(_, waiting)| *waiting == series)
        {
            waiting.remove(session_ref);
            true
        } else {
            false
        }
    }

    /// Drop the read waiting for `session_ref`, if any.
    pub(crate) fn forget(&self, session_ref: &str) {
        self.waiting().remove(session_ref);
    }

    /// For the module's health: how many sessions have a read waiting to be tried again,
    /// how many reads before a window were refused by cause, and how many sessions had a
    /// read refused because the index and the host disagree.
    pub(crate) fn health(&self) -> Value {
        json!({
            "waiting": self.waiting().len(),
            "refused": *self.causes.lock().unwrap_or_else(|p| p.into_inner()),
            "index_mismatch_sessions": self.mismatched.lock().unwrap_or_else(|p| p.into_inner()).len(),
        })
    }

    /// Make the first wait `first`, for tests that can't wait the real one.
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn set_first_wait(&self, first: Duration) {
        *self.first.lock().unwrap() = first;
    }
}

/// How an attempt ended without an answer.
enum Missed {
    /// The store or the host still can't be read: try again later.
    Passing,
    /// Something a later attempt can't change, or that another path tells the provider
    /// of: the series ends.
    Ended(String),
}

impl Runner {
    /// A provider's read `params` of `session_ref`, before its window, failed for `why`:
    /// log it, count it, and answer its refusal. A read that may be answered later is tried
    /// again in the background ([`ReadRetries`]).
    pub(super) fn read_failed(
        &self,
        session_ref: &str,
        selection: &crate::neutral::serve::Selection,
        why: &'static str,
        params: &Value,
    ) -> crate::runner::Refusal {
        let passing = before::passing(why);
        let cause = if passing {
            super::READ_FAILED
        } else {
            super::INDEX_MISMATCH
        };
        tracing::warn!(target: "compaction", session = %session_ref, select = selection.kind,
            named = selection.named, after_ordinal = selection.after_ordinal,
            limit = selection.limit, cause, why,
            "a read before the window was refused without reading the whole transcript");
        let retries = &self.read_retries;
        *retries
            .causes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(why.to_owned())
            .or_default() += 1;
        if passing {
            self.retry_read_later(session_ref, params.clone());
        } else {
            retries
                .mismatched
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(session_ref.to_owned());
        }
        super::read_refused(why)
    }

    /// A provider's read of `session_ref` was answered: a read of it waiting to be tried
    /// again is answered too.
    pub(super) fn read_answered(&self, session_ref: &str) {
        self.read_retries.forget(session_ref);
    }

    /// Keep `params` as `session_ref`'s waiting read, replacing any, and try it again in
    /// the background.
    fn retry_read_later(&self, session_ref: &str, params: Value) {
        let retries = &self.read_retries;
        let series = retries.series.fetch_add(1, Ordering::Relaxed) + 1;
        retries
            .waiting()
            .insert(session_ref.to_owned(), (params, series));
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let first = *retries.first.lock().unwrap_or_else(|p| p.into_inner());
        runtime.spawn(retry_series(
            self.self_ref.clone(),
            session_ref.to_owned(),
            series,
            first,
        ));
    }

    /// One attempt at `params`, a read of `session_ref` before its window.
    async fn retry_read(&self, session_ref: &str, params: &Value) -> Result<(), Missed> {
        let session = match self.session(session_ref) {
            Ok(Some(session)) if session.expired_at.is_none() => session,
            Ok(_) => return Err(Missed::Ended("the session is gone".into())),
            Err(_) => return Err(Missed::Passing),
        };
        let compaction = self
            .compaction()
            .ok_or_else(|| Missed::Ended("this module holds no compaction state".into()))?;
        let (rows, entries, window) = self
            .compaction_transcript_as(session_ref, &session, Read::Window(None))
            .await
            .map_err(|_| Missed::Passing)?;
        // A session with no cut now has nothing before its window: its provider's read is
        // answered from the window.
        let Some(base) = window else {
            return Ok(());
        };
        let beside = before::Window {
            entries: &entries,
            rows: &rows,
            base: &base,
        };
        let declared = compaction.sessions.numbers_unknown_declared(session_ref);
        match self
            .read_before_window(session_ref, &session, params, &beside, declared)
            .await
        {
            Ok(_) => Ok(()),
            // A read naming part numbers that falls back to the whole transcript is
            // answered that way.
            Err(before::NotRead::Failed(why)) if before::passing(why) => Err(Missed::Passing),
            Err(before::NotRead::Filling) => {
                // The fill's own notice tells the provider once the numbers are there.
                self.number_fill_refused(session_ref);
                Err(Missed::Ended(super::INDEX_FILLING.into()))
            }
            Err(other) => Err(Missed::Ended(format!("{other:?}"))),
        }
    }
}

/// Try `session_ref`'s waiting read of series `series` again, first after `first`, then
/// after a wait doubling up to [`MOST`], until it is answered or the series ends. Once it
/// is answered the session's provider gets one notice ([`super::Compaction::wake`]).
async fn retry_series(runner: Weak<Runner>, session_ref: String, series: u64, first: Duration) {
    let mut wait = first;
    loop {
        tokio::time::sleep(wait).await;
        let Some(runner) = runner.upgrade() else {
            return;
        };
        if runner.read_retries.current(&session_ref, series).is_none() {
            return;
        }
        let Ok(_slot) = runner.read_retries.slots.acquire().await else {
            return;
        };
        let Some(params) = runner.read_retries.current(&session_ref, series) else {
            return;
        };
        #[cfg(any(test, feature = "test-seams"))]
        runner.read_retries.attempts.fetch_add(1, Ordering::Relaxed);
        match runner.retry_read(&session_ref, &params).await {
            Ok(()) => {
                if runner.read_retries.end(&session_ref, series) {
                    tracing::info!(target: "compaction", session = %session_ref,
                        "a read refused because the store or the host couldn't be read can be answered now; its provider is told to read again");
                    if let Some(compaction) = runner.compaction() {
                        compaction.sessions.wake(&session_ref);
                    }
                    runner.compaction_wrote(&session_ref);
                }
                return;
            }
            Err(Missed::Passing) => wait = (wait * 2).min(MOST),
            Err(Missed::Ended(why)) => {
                if runner.read_retries.end(&session_ref, series) {
                    tracing::info!(target: "compaction", session = %session_ref, why,
                        "a read refused because the store or the host couldn't be read is no longer tried again");
                }
                return;
            }
        }
    }
}
