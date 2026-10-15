//! Per-lineage in-flight cohort tracking for causal freshness decisions.
//!
//! Usage replacement and response-gap observations both need to know whether a
//! request began while its exact lineage was idle. Completion order cannot answer
//! that question, so the proxy freezes the answer at lineage resolution and keeps
//! the entry active until the response reaches its true terminal outcome.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

/// Idle lineages are forgotten after 2 hours.
///
/// The last clean completion recorded here lets the gateway tell Magic Context
/// that a session's provider cache has expired, so a fold then costs nothing because
/// the cache is already cold. Cache markers can live an hour, so the record has to
/// outlast the longest cache TTL: forgetting it sooner would make every long idle
/// gap look like a first request and skip that fold.
pub const LINEAGE_COHORT_IDLE_TTL_MS: i64 = 2 * 60 * 60 * 1000;

/// An abandoned active entry is reaped after 30 minutes so a leaked request cannot
/// suppress freshness forever. Response bodies have no hard lifetime bound, so a
/// reap is treated as an unclean terminal: predecessor-gap observations fail quiet
/// until a later real clean finish re-establishes trustworthy completion state.
pub const LINEAGE_COHORT_REAP_TTL_MS: i64 = 30 * 60 * 1000;

#[derive(Debug, Default)]
struct Cohort {
    active: BTreeMap<u64, ActiveRequest>,
    last_finished_at_ms: Option<i64>,
    last_finished_clean: bool,
    last_outgoing: Option<OutgoingCache>,
    last_touch_ms: i64,
}

#[derive(Debug)]
struct ActiveRequest {
    began_at_ms: i64,
    outgoing: OutgoingCacheRecorder,
}

/// Cache facts read from the request sent to the provider: a requested TTL can be
/// rejected or inherited, so a planned policy is not evidence of the cache lifetime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutgoingCache {
    pub lineage_id: String,
    pub model: String,
    /// Longest marker lifetime; absent if no marker or an unknown policy was sent.
    pub ttl_ms: Option<u64>,
}

/// Records outgoing cache details without owning the request's completion state.
#[derive(Debug, Clone, Default)]
pub struct OutgoingCacheRecorder(Arc<Mutex<Option<OutgoingCache>>>);

impl OutgoingCacheRecorder {
    pub fn record(&self, outgoing: OutgoingCache) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(outgoing);
    }

    fn snapshot(&self) -> Option<OutgoingCache> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

/// The causal facts frozen before a request is inserted into its lineage cohort.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BeginTicket {
    pub idle_at_begin: bool,
    pub prev_clean_completed_at_ms: Option<i64>,
}

/// A cloneable handle to exact-lineage in-flight state.
#[derive(Debug, Clone, Default)]
pub struct LineageCohort {
    inner: Arc<Mutex<HashMap<String, Cohort>>>,
}

impl LineageCohort {
    pub fn new() -> Self {
        Self::default()
    }

    /// Freeze whether the lineage was idle, then register this ingress sequence.
    pub fn begin(&self, key: &str, sequence: u64, now_ms: i64) -> BeginTicket {
        self.begin_inner(key, sequence, now_ms).0
    }

    fn begin_inner(
        &self,
        key: &str,
        sequence: u64,
        now_ms: i64,
    ) -> (BeginTicket, Option<OutgoingCache>, OutgoingCacheRecorder) {
        let mut cohorts = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let cohort = cohorts.entry(key.to_string()).or_default();
        let idle_at_begin = cohort.active.is_empty();
        let prev_clean_completed_at_ms = if idle_at_begin && cohort.last_finished_clean {
            cohort.last_finished_at_ms
        } else {
            None
        };
        let previous_outgoing = idle_at_begin
            .then(|| cohort.last_outgoing.clone())
            .flatten();
        let outgoing = OutgoingCacheRecorder::default();
        cohort.active.insert(
            sequence,
            ActiveRequest {
                began_at_ms: now_ms,
                outgoing: outgoing.clone(),
            },
        );
        cohort.last_touch_ms = now_ms;
        (
            BeginTicket {
                idle_at_begin,
                prev_clean_completed_at_ms,
            },
            previous_outgoing,
            outgoing,
        )
    }

    /// Remove one active request and record its terminal outcome.
    ///
    /// A missing sequence was already reaped or finished. It is inert so a late
    /// zombie cannot overwrite the terminal state observed by newer requests.
    pub fn finish(&self, key: &str, sequence: u64, clean: bool, now_ms: i64) {
        let mut cohorts = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(cohort) = cohorts.get_mut(key) else {
            return;
        };
        let Some(active) = cohort.active.remove(&sequence) else {
            return;
        };
        cohort.last_finished_at_ms = Some(now_ms);
        cohort.last_finished_clean = clean;
        cohort.last_outgoing = active.outgoing.snapshot();
        cohort.last_touch_ms = now_ms;
    }

    /// Begin a request with an RAII terminal guard.
    pub fn track(&self, key: &str, sequence: u64, now_ms: i64) -> LineageRequest {
        let (ticket, previous_outgoing, outgoing) = self.begin_inner(key, sequence, now_ms);
        LineageRequest {
            cohort: self.clone(),
            key: key.to_string(),
            sequence,
            ticket,
            previous_outgoing,
            outgoing,
            finished: false,
        }
    }

    /// Reap abandoned active entries, then evict whole keys only when they are idle.
    /// Returns `(reaped_entries, evicted_keys)`.
    pub fn sweep(&self, now_ms: i64) -> (usize, usize) {
        let mut cohorts = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut reaped_entries = 0;
        for cohort in cohorts.values_mut() {
            let before = cohort.active.len();
            cohort.active.retain(|_, active| {
                now_ms.saturating_sub(active.began_at_ms) < LINEAGE_COHORT_REAP_TTL_MS
            });
            let reaped = before - cohort.active.len();
            if reaped > 0 {
                // Reaping means terminal truth was lost. Suppress predecessor gaps
                // rather than risk claiming a still-live stream had completed.
                cohort.last_finished_at_ms = Some(now_ms);
                cohort.last_finished_clean = false;
                cohort.last_outgoing = None;
                cohort.last_touch_ms = now_ms;
            }
            reaped_entries += reaped;
        }
        let before = cohorts.len();
        cohorts.retain(|_, cohort| {
            !cohort.active.is_empty()
                || now_ms.saturating_sub(cohort.last_touch_ms) < LINEAGE_COHORT_IDLE_TTL_MS
        });
        (reaped_entries, before - cohorts.len())
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }
}

/// Exactly-once terminal ownership for one begun lineage request.
///
/// Explicit terminal paths call [`finish`](Self::finish). Cancellation, panic, or
/// response-body drop falls back to a non-clean finish from `Drop`.
#[derive(Debug)]
pub struct LineageRequest {
    cohort: LineageCohort,
    key: String,
    sequence: u64,
    ticket: BeginTicket,
    previous_outgoing: Option<OutgoingCache>,
    outgoing: OutgoingCacheRecorder,
    finished: bool,
}

impl LineageRequest {
    pub fn ticket(&self) -> BeginTicket {
        self.ticket
    }

    pub fn previous_outgoing(&self) -> Option<&OutgoingCache> {
        self.previous_outgoing.as_ref()
    }

    pub fn outgoing_recorder(&self) -> OutgoingCacheRecorder {
        self.outgoing.clone()
    }

    pub fn sequence(&self) -> u64 {
        self.sequence
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn finish(&mut self, clean: bool, now_ms: i64) {
        if self.finished {
            return;
        }
        self.cohort.finish(&self.key, self.sequence, clean, now_ms);
        self.finished = true;
    }
}

impl Drop for LineageRequest {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let now_ms = i64::try_from(crate::capture::now_ms()).unwrap_or(i64::MAX);
        self.cohort.finish(&self.key, self.sequence, false, now_ms);
        self.finished = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn begin_freezes_idle_and_clean_predecessor_facts() {
        let cohort = LineageCohort::new();
        let first = cohort.begin("k", 1, 10);
        assert_eq!(
            first,
            BeginTicket {
                idle_at_begin: true,
                prev_clean_completed_at_ms: None,
            }
        );
        let overlapping = cohort.begin("k", 2, 20);
        assert!(!overlapping.idle_at_begin);
        assert_eq!(overlapping.prev_clean_completed_at_ms, None);

        cohort.finish("k", 1, true, 100);
        cohort.finish("k", 2, true, 200);
        let recovered = cohort.begin("k", 3, 300);
        assert!(recovered.idle_at_begin);
        assert_eq!(recovered.prev_clean_completed_at_ms, Some(200));
    }

    #[test]
    fn dirty_terminal_suppresses_only_the_immediate_successor_gap() {
        let cohort = LineageCohort::new();
        cohort.begin("k", 1, 10);
        cohort.finish("k", 1, false, 100);
        let after_error = cohort.begin("k", 2, 200);
        assert!(after_error.idle_at_begin);
        assert_eq!(after_error.prev_clean_completed_at_ms, None);

        cohort.finish("k", 2, true, 300);
        let recovered = cohort.begin("k", 3, 400);
        assert_eq!(recovered.prev_clean_completed_at_ms, Some(300));
    }

    #[test]
    fn duplicate_finish_is_inert() {
        let cohort = LineageCohort::new();
        cohort.begin("duplicate", 1, 10);
        cohort.finish("duplicate", 1, true, 100);
        cohort.finish("duplicate", 1, false, 200);
        assert_eq!(
            cohort.begin("duplicate", 2, 300).prev_clean_completed_at_ms,
            Some(100)
        );
    }

    #[test]
    fn reap_fails_quiet_then_a_real_clean_finish_recovers() {
        let cohort = LineageCohort::new();
        let sweep_at = LINEAGE_COHORT_REAP_TTL_MS + 1_000;

        // A long-lived request remains active while a newer overlap completes cleanly.
        // Without the unclean reap marker, the next begin would expose that clean
        // timestamp even though the old stream may still be live.
        cohort.begin("reaped", 3, 0);
        cohort.begin("reaped", 4, sweep_at - 10);
        cohort.finish("reaped", 4, true, sweep_at - 5);
        assert_eq!(cohort.sweep(sweep_at), (1, 0));
        cohort.finish("reaped", 3, true, sweep_at + 1);

        let mut successor = cohort.track("reaped", 5, sweep_at + 2);
        assert!(successor.ticket().idle_at_begin);
        assert_eq!(successor.ticket().prev_clean_completed_at_ms, None);

        successor.finish(true, sweep_at + 10);
        assert_eq!(
            cohort
                .begin("reaped", 6, sweep_at + 20)
                .prev_clean_completed_at_ms,
            Some(sweep_at + 10)
        );
    }

    #[test]
    fn active_guard_prevents_whole_key_eviction() {
        let cohort = LineageCohort::new();
        cohort.begin("active", 1, 1);
        let before_reap = LINEAGE_COHORT_REAP_TTL_MS - 1;
        assert_eq!(cohort.sweep(before_reap), (0, 0));
        assert_eq!(cohort.len(), 1);
    }

    #[test]
    fn clean_completion_survives_an_idle_gap_longer_than_the_one_hour_cache() {
        let cohort = LineageCohort::new();
        cohort.begin("long-idle", 1, 0);
        cohort.finish("long-idle", 1, true, 1_000);
        let after_61_minutes = 1_000 + 61 * 60 * 1000;
        assert_eq!(cohort.sweep(after_61_minutes), (0, 0));
        let next = cohort.begin("long-idle", 2, after_61_minutes);
        assert!(next.idle_at_begin);
        assert_eq!(next.prev_clean_completed_at_ms, Some(1_000));
    }

    #[test]
    fn idle_key_is_evicted_after_its_own_ttl() {
        let cohort = LineageCohort::new();
        cohort.begin("idle", 1, 10);
        cohort.finish("idle", 1, true, 20);

        assert_eq!(cohort.sweep(20 + LINEAGE_COHORT_IDLE_TTL_MS), (0, 1));
        assert_eq!(cohort.len(), 0);
    }

    #[test]
    fn guard_drop_finishes_dirty_exactly_once() {
        let cohort = LineageCohort::new();
        {
            let _request = cohort.track("k", 1, 10);
        }
        let next = cohort.begin("k", 2, 20);
        assert!(next.idle_at_begin);
        assert_eq!(next.prev_clean_completed_at_ms, None);
    }
}
