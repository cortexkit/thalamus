//! Which session a recovery pass starts next.
use super::Recovery;
use std::collections::BTreeSet;
use std::ops::Bound;

impl Recovery {
    /// The next session a recovery pass may start, and whether an operation waits on it:
    /// an eligible session some caller's operation is waiting on, if there is one, else the
    /// first eligible pending one after `cursor`, wrapping around at most once. A session
    /// is eligible while it is pending, not yet `attempted` by this pass, not `skipped` by
    /// this pick, and its retry is due.
    ///
    /// The walk resumes where the pass's previous pick stopped, so a start that scans
    /// every stored session walks each about once. Listing every eligible session for
    /// each pick made that scan quadratic in the number of sessions, under the lock that
    /// operations waiting for recovery take too.
    pub(super) fn next_candidate(
        &self,
        attempted: &BTreeSet<String>,
        skipped: &BTreeSet<String>,
        cursor: Option<&String>,
        now: tokio::time::Instant,
    ) -> Option<(String, bool)> {
        let eligible = |key: &String| {
            #[cfg(any(test, feature = "test-seams"))]
            crate::runner::tests_sweep_cost::count(WALKED, 1);
            self.pending.contains(key)
                && !attempted.contains(key)
                && !skipped.contains(key)
                && self
                    .retries
                    .get(key)
                    .is_none_or(|retry| retry.next_attempt <= now)
        };
        if let Some(key) = self.priority.iter().find(|key| eligible(key)) {
            return Some((key.clone(), true));
        }
        let start = cursor.map_or(Bound::Unbounded, Bound::Excluded);
        let ahead = self.pending.range::<String, _>((start, Bound::Unbounded));
        let behind = cursor
            .into_iter()
            .flat_map(|cursor| self.pending.range::<String, _>(..=cursor));
        ahead
            .chain(behind)
            .find(|key| !self.priority.contains(key) && eligible(key))
            .map(|key| (key.clone(), false))
    }
}

/// The test counter of sessions a pick looked at.
#[cfg(any(test, feature = "test-seams"))]
const WALKED: &str = "recovery sessions walked";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::{stand_in, tests_sweep_cost};

    /// A start's scan with `sessions` pending sessions none of which the store holds, so
    /// each recovers at once: how many sessions the picks looked at in all.
    async fn walked(sessions: usize) -> usize {
        let rig = stand_in::fixture();
        {
            let mut state = rig.runner.recovery.lock().unwrap();
            state.pending = (0..sessions).map(|n| format!("scan-{n:05}")).collect();
        }
        let (result, walked) =
            tests_sweep_cost::count_work_async(WALKED, rig.runner.recover_pending()).await;
        result.unwrap();
        assert!(
            rig.runner.recovery.lock().unwrap().pending.is_empty(),
            "every session was recovered"
        );
        walked
    }

    /// The picks of one scan look at each pending session a bounded number of times, so
    /// the scan's cost follows the number of sessions, not its square. Before, each pick
    /// listed every eligible session: 2,000 sessions took about two million looks
    /// (n²/2), 500 about 125,000.
    #[tokio::test]
    async fn a_start_scan_walks_each_pending_session_a_bounded_number_of_times() {
        for sessions in [500, 2_000] {
            let walked = walked(sessions).await;
            assert!(
                walked <= 3 * sessions,
                "{sessions} pending sessions took {walked} looks"
            );
        }
    }
}
