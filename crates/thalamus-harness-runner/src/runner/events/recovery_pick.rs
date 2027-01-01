//! Which session a recovery pass starts next.
use super::Recovery;
use std::collections::BTreeSet;
use std::ops::Bound;

impl Recovery {
    /// The next session a recovery pass may start, and whether an operation waits on it:
    /// an eligible session some caller's operation is waiting on, if there is one, else the
    /// first eligible pending one after `cursor`, wrapping around at most once. A session
    /// is eligible while it is pending, not being recovered, not waiting for its host's start,
    /// not `skipped` by this pick, and its retry is due.
    ///
    /// The walk resumes where the pass's previous pick stopped, so a start that scans
    /// every stored session walks each about once. Listing every eligible session for
    /// each pick made that scan quadratic in the number of sessions, under the lock that
    /// operations waiting for recovery take too.
    pub(super) fn next_candidate(
        &self,
        skipped: &BTreeSet<String>,
        cursor: Option<&String>,
        now: tokio::time::Instant,
    ) -> Option<(String, bool)> {
        let eligible = |key: &String| {
            #[cfg(any(test, feature = "test-seams"))]
            crate::runner::tests_sweep_cost::count(WALKED, 1);
            self.pending.contains(key)
                && !self.active.contains(key)
                && !self.awaits_start.contains(key)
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

    /// More chats of a starting host than a pass has places, all listed before the other chat.
    #[tokio::test]
    async fn chats_of_a_starting_host_leave_the_places_to_the_others() {
        use crate::runner::{held_ends::HeldHost, host};
        let rig = stand_in::fixture_for_harness_move(host::OPENCODE2, host::CLAUDE_CODE);
        // An ended chat recovers at once.
        let put = |key: &str, harness: &str, ended: bool| {
            let entry = serde_json::json!({"harness": harness, "session": key,
                "project_root": "/synthetic", "lineage": "line", "lineage_no": 1,
                "owner": {"principal": {"kind": "reserved", "module_id": "prefrontal-core"}},
                "key": key, "launch": {"session_ref": key, "project_root": "/synthetic",
                    "open_id": uuid::Uuid::nil()},
                "baseline": {"items": [], "tool_names": [], "accepted_generation": 0,
                    "applied_generation": 0, "rungs": {"tools": [], "system_text": []}},
                "host": {"id": key, "native_id": key,
                    "host": {"id": harness, "harness": harness}},
                "admission_send_id": "", "last_activity": 10, "ended_reason": ended.then_some("released")});
            serde_json::from_value::<crate::runner::SessionRecord>(entry.clone()).unwrap();
            let store = &rig.runner.store;
            store.write(key, |tx| tx.put_session(&entry, 10)).unwrap();
            // A start visits the chats that have a window.
            let window =
                "INSERT OR IGNORE INTO harness_runner_window(session_ref,lineage,first_ordinal)
                          VALUES (?1,'line',1)";
            store.write(key, |tx| tx.tx.execute(window, [key])).unwrap();
        };
        let chats: Vec<String> = (0..super::super::RECOVERY_CONCURRENCY + 2)
            .map(|n| format!("a-{n}"))
            .collect();
        for key in &chats {
            put(key, host::OPENCODE2, false);
        }
        put("b", host::CLAUDE_CODE, true);

        let server = HeldHost::Opencode2;
        rig.runner.host_starting(server.clone());
        rig.runner.recover().await.unwrap();
        rig.runner.recovery_ready("b").unwrap();
        for key in &chats {
            assert!(rig.runner.recovery_ready(key).is_err(), "{key}");
        }
        assert!(rig.runner.recovery.lock().unwrap().retries.is_empty());
        assert!(!rig.runner.recover_pending().await.unwrap());

        let runner = rig.runner.clone();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        let asked = tokio::spawn(async move { runner.wait_for_recovery("a-0", deadline).await });
        tokio::task::yield_now().await;
        assert!(!asked.is_finished());
        for key in &chats {
            put(key, host::OPENCODE2, true);
        }
        rig.runner.host_started(&server);
        rig.runner.recover_pending().await.unwrap();
        asked.await.unwrap().unwrap();
        for key in &chats {
            rig.runner.recovery_ready(key).unwrap();
        }
    }

    /// Somebody asks for a chat while its server starts. The chat goes ahead of the others as
    /// soon as the server is there, although nobody asks again.
    #[tokio::test]
    async fn a_chat_asked_for_during_its_hosts_start_goes_first_after_it() {
        use crate::runner::{held_ends::HeldHost, host};
        use tokio::time::Instant;
        let rig = stand_in::fixture_for(host::OPENCODE2);
        for key in ["background", "requested"] {
            let session = serde_json::json!({"harness": host::OPENCODE2, "session": key,
                "project_root": "/synthetic", "lineage": "line", "lineage_no": 1,
                "owner": {"principal": {"kind": "reserved", "module_id": "prefrontal-core"}},
                "key": key, "launch": {"session_ref": key, "project_root": "/synthetic",
                    "open_id": uuid::Uuid::nil()},
                "baseline": {"items": [], "tool_names": [], "accepted_generation": 0,
                    "applied_generation": 0, "rungs": {"tools": [], "system_text": []}},
                "host": {"id": key, "native_id": key,
                    "host": {"id": host::OPENCODE2, "harness": host::OPENCODE2}},
                "admission_send_id": "", "last_activity": 10});
            let store = &rig.runner.store;
            store.write(key, |tx| tx.put_session(&session, 10)).unwrap();
        }
        {
            let mut state = rig.runner.recovery.lock().unwrap();
            state.scan = crate::runner::events::RecoveryScan::Complete;
            state.pending = ["background".into(), "requested".into()].into();
        }
        let server = HeldHost::Opencode2;
        rig.runner.host_starting(server.clone());
        let runner = rig.runner.clone();
        let deadline = Instant::now() + std::time::Duration::from_secs(30);
        let asked =
            tokio::spawn(async move { runner.wait_for_recovery("requested", deadline).await });
        while rig.runner.recovery.lock().unwrap().priority.is_empty() {
            tokio::task::yield_now().await;
        }
        rig.runner.recover_pending().await.unwrap();
        assert!(!asked.is_finished());
        rig.runner.host_started(&server);
        let state = rig.runner.recovery.lock().unwrap();
        let next = state.next_candidate(&BTreeSet::new(), None, Instant::now());
        asked.abort();
        assert_eq!(next, Some(("requested".into(), true)));
    }
}
