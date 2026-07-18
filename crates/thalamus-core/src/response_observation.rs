use crate::{LineageCohort, LineageRequest};

/// Adapter that supplies exact-lineage predecessor completion timestamps to the
/// transform request from the shared in-flight cohort.
///
/// The predecessor completion is recomputed for every begin. There is no pending
/// latch to poison future requests after an overlap or failed response.
#[derive(Debug, Clone, Default)]
pub struct ResponseObservationStore {
    cohort: LineageCohort,
}

impl ResponseObservationStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_cohort(cohort: LineageCohort) -> Self {
        Self { cohort }
    }

    /// Start one request and return ownership of its exactly-once terminal finish.
    pub fn begin_request(&self, key: &str, sequence: u64, now_ms: i64) -> Option<LineageRequest> {
        (sequence != 0).then(|| self.cohort.track(key, sequence, now_ms))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completed_predecessor_is_returned_to_the_next_idle_begin() {
        let store = ResponseObservationStore::new();
        let mut first = store.begin_request("a", 1, 10).unwrap();
        assert_eq!(first.ticket().prev_clean_completed_at_ms, None);
        first.finish(true, 100);

        let second = store.begin_request("a", 2, 200).unwrap();
        assert_eq!(second.ticket().prev_clean_completed_at_ms, Some(100));
    }

    #[test]
    fn latest_completes_first_overlap_fails_quiet_until_lineage_is_idle() {
        let store = ResponseObservationStore::new();
        let mut first = store.begin_request("a", 1, 10).unwrap();
        let mut second = store.begin_request("a", 2, 20).unwrap();
        assert!(!second.ticket().idle_at_begin);
        assert_eq!(second.ticket().prev_clean_completed_at_ms, None);

        second.finish(true, 100);
        let overlapping_successor = store.begin_request("a", 3, 110).unwrap();
        assert!(!overlapping_successor.ticket().idle_at_begin);
        assert_eq!(
            overlapping_successor.ticket().prev_clean_completed_at_ms,
            None
        );
        drop(overlapping_successor);
        first.finish(true, 200);

        let recovered = store.begin_request("a", 4, 300).unwrap();
        assert!(recovered.ticket().idle_at_begin);
        assert_eq!(recovered.ticket().prev_clean_completed_at_ms, Some(200));
    }

    #[test]
    fn error_does_not_permanently_poison_later_clean_turns() {
        let store = ResponseObservationStore::new();
        let mut failed = store.begin_request("a", 1, 10).unwrap();
        failed.finish(false, 100);

        let mut after_error = store.begin_request("a", 2, 200).unwrap();
        assert_eq!(after_error.ticket().prev_clean_completed_at_ms, None);
        after_error.finish(true, 300);

        let recovered = store.begin_request("a", 3, 400).unwrap();
        assert_eq!(recovered.ticket().prev_clean_completed_at_ms, Some(300));
    }
}
