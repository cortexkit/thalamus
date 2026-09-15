//! Process-local monotonic fencing for Magic Context durable row generations.
//!
//! A request may complete after a newer request for the same resolved lineage. Once a
//! generation has been observed in this process, an older response must never be sent to
//! the provider. The tracker is intentionally process-local: a process restart terminates
//! all requests that could still carry an older response.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowVersionObservation {
    Accepted,
    Stale { max_seen: u64 },
}

/// An exact-lineage permit held from durable-generation admission through upstream
/// response headers. It is deliberately non-cloneable.
#[must_use]
pub struct LineageSendPermit {
    _guard: tokio::sync::OwnedMutexGuard<()>,
}

impl std::fmt::Debug for LineageSendPermit {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("LineageSendPermit").finish()
    }
}

/// Process-lifetime state. Entries are not idle-evicted because an older transform can
/// still be in flight before it acquires the send gate.
#[derive(Debug, Clone, Default)]
pub struct RowVersionTracker {
    inner: Arc<Mutex<RowVersionState>>,
    d5_scopes: Arc<crate::d5_admission::ScopeAdmissionRegistry>,
    d5_jobs: Arc<std::sync::OnceLock<crate::d5_admission::DurableJobGate>>,
}

#[derive(Debug, Default)]
struct RowVersionState {
    max_by_lineage: HashMap<String, u64>,
    send_gates: HashMap<String, Arc<tokio::sync::Mutex<()>>>,
}

impl RowVersionTracker {
    /// Preserve D5 gates across value-leg reattachments just as row-version gates
    /// survive them. Connection tokens remain separate from these durable jobs.
    pub fn d5_admission_state(
        &self,
    ) -> (
        Arc<crate::d5_admission::ScopeAdmissionRegistry>,
        crate::d5_admission::DurableJobGate,
    ) {
        let jobs = self
            .d5_jobs
            .get_or_init(crate::proxy::default_durable_job_gate)
            .clone();
        (Arc::clone(&self.d5_scopes), jobs)
    }

    /// Serialize and admit one exact-lineage generation before local rendering begins.
    pub async fn admit(
        &self,
        lineage: &str,
        version: u64,
    ) -> (RowVersionObservation, LineageSendPermit) {
        let guard = self.send_gate(lineage).lock_owned().await;
        let observation = self.observe(lineage, version);
        (observation, LineageSendPermit { _guard: guard })
    }

    /// Atomically compare `version` with the greatest generation observed for `lineage`.
    /// Equal generations are accepted to support idempotent retries.
    pub(crate) fn observe(&self, lineage: &str, version: u64) -> RowVersionObservation {
        let mut state = match self.inner.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        match state.max_by_lineage.get_mut(lineage) {
            Some(max_seen) if version < *max_seen => RowVersionObservation::Stale {
                max_seen: *max_seen,
            },
            Some(max_seen) => {
                *max_seen = (*max_seen).max(version);
                RowVersionObservation::Accepted
            }
            None => {
                state.max_by_lineage.insert(lineage.to_string(), version);
                RowVersionObservation::Accepted
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn max_seen(&self, lineage: &str) -> Option<u64> {
        let state = match self.inner.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        state.max_by_lineage.get(lineage).copied()
    }

    /// Return the process-local send gate for one exact conversation lineage.
    /// Callers hold this from generation admission through upstream response headers.
    pub(crate) fn send_gate(&self, lineage: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut state = match self.inner.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        Arc::clone(
            state
                .send_gates
                .entry(lineage.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_first_equal_and_newer_but_rejects_older() {
        let tracker = RowVersionTracker::default();
        assert_eq!(
            tracker.observe("lineage", 4),
            RowVersionObservation::Accepted
        );
        assert_eq!(
            tracker.observe("lineage", 4),
            RowVersionObservation::Accepted
        );
        assert_eq!(
            tracker.observe("lineage", 6),
            RowVersionObservation::Accepted
        );
        assert_eq!(
            tracker.observe("lineage", 5),
            RowVersionObservation::Stale { max_seen: 6 }
        );
        assert_eq!(tracker.max_seen("lineage"), Some(6));
    }

    #[tokio::test]
    async fn send_gate_serializes_one_lineage_but_not_distinct_lineages() {
        let tracker = RowVersionTracker::default();
        let first = tracker.send_gate("parent").lock_owned().await;

        let same = tracker.send_gate("parent");
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), same.lock_owned())
                .await
                .is_err(),
            "the same lineage must wait for send admission"
        );
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(10),
                tracker.send_gate("subagent").lock_owned(),
            )
            .await
            .is_ok(),
            "distinct lineages must not block each other"
        );

        drop(first);
        assert!(tokio::time::timeout(
            std::time::Duration::from_millis(50),
            tracker.send_gate("parent").lock_owned(),
        )
        .await
        .is_ok());
    }

    #[tokio::test]
    async fn generation_observation_inside_gate_prevents_overtaking() {
        let tracker = RowVersionTracker::default();
        let first = tracker.send_gate("lineage").lock_owned().await;
        assert_eq!(
            tracker.observe("lineage", 1),
            RowVersionObservation::Accepted
        );

        let later = tracker.clone();
        let task = tokio::spawn(async move {
            let _guard = later.send_gate("lineage").lock_owned().await;
            later.observe("lineage", 2)
        });
        tokio::task::yield_now().await;
        assert_eq!(tracker.max_seen("lineage"), Some(1));

        drop(first);
        assert_eq!(task.await.unwrap(), RowVersionObservation::Accepted);
        assert_eq!(tracker.max_seen("lineage"), Some(2));
        assert_eq!(
            tracker.observe("lineage", 1),
            RowVersionObservation::Stale { max_seen: 2 }
        );
    }

    #[tokio::test]
    async fn newer_admission_blocks_older_before_local_finalization() {
        let tracker = RowVersionTracker::default();
        let (newer_observation, newer_permit) = tracker.admit("lineage", 11).await;
        assert_eq!(newer_observation, RowVersionObservation::Accepted);
        assert_eq!(tracker.max_seen("lineage"), Some(11));

        let older = tracker.clone();
        let task = tokio::spawn(async move { older.admit("lineage", 10).await.0 });
        tokio::task::yield_now().await;
        assert!(
            !task.is_finished(),
            "older generation must wait at admission"
        );

        drop(newer_permit);
        assert_eq!(
            task.await.unwrap(),
            RowVersionObservation::Stale { max_seen: 11 }
        );
    }

    #[test]
    fn lineages_are_independent() {
        let tracker = RowVersionTracker::default();
        tracker.observe("parent", 9);
        assert_eq!(
            tracker.observe("subagent", 1),
            RowVersionObservation::Accepted
        );
        assert_eq!(tracker.max_seen("parent"), Some(9));
        assert_eq!(tracker.max_seen("subagent"), Some(1));
    }
}
