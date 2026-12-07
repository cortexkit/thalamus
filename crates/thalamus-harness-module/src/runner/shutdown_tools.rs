//! Admission and settlement of plan tools during a daemon-wide shutdown.

use super::Runner;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{watch, Notify},
    time::Instant,
};

// For a 20 s accepting notice, ask eligible providers to yield at +6.5 s: they
// get the role's full 5 s window and the host gets 500 ms to record the reply.
// At +12 s, answer any remaining keyed calls as unknown and give the hosts up
// to 2 s to journal those results (including a normal 1 s history sweep).
// Readiness is due by +14 s, leaving 6 s of the notice for module teardown.
// The daemon closes forwarding within about 2.5 s of readiness and can signal
// modules at +29 s; replying before the notice expires gives host stops time to run.
const YIELD_WINDOW: Duration =
    Duration::from_millis(cortexkit_role_tool_provider::CALL_YIELD_DEADLINE_MS);
const YIELD_RESULT_MARGIN: Duration = Duration::from_millis(500);
pub(crate) const UNKNOWN_JOURNAL_WINDOW: Duration = Duration::from_secs(2);
pub(crate) const SHUTDOWN_TEARDOWN_RESERVE: Duration = Duration::from_secs(6);

#[derive(Clone, Copy, Default)]
enum Unanswered {
    #[default]
    Waiting,
    PublishBy(Instant),
    Cut,
}

pub(crate) fn known(outcome: &serde_json::Value) -> bool {
    matches!(
        outcome["outcome"].as_str(),
        Some("completed" | "provider_error")
    )
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Counts {
    pub finished: usize,
    pub handed_back: usize,
    pub unknown: usize,
}

#[derive(Default)]
struct State {
    fenced: bool,
    accepting: bool,
    active: usize,
    counts: Counts,
}

#[derive(Default)]
pub(super) struct Calls {
    state: Mutex<State>,
    changed: Notify,
    unanswered: watch::Sender<Unanswered>,
}

impl Calls {
    /// Take a place in the drain's wait set, or refuse to dispatch. The caller does
    /// this inside the write that records a keyed dispatch, before inserting the call.
    pub(super) fn admit(self: &Arc<Self>) -> Option<Dispatch> {
        let mut state = self.state.lock().unwrap();
        if state.fenced {
            return None;
        }
        state.active += 1;
        Some(Dispatch {
            calls: self.clone(),
            settled: None,
        })
    }

    pub(super) fn fenced(&self) -> bool {
        self.state.lock().unwrap().fenced
    }

    pub(super) fn publishing_unknown(&self) -> bool {
        matches!(*self.unanswered.borrow(), Unanswered::PublishBy(deadline) if Instant::now() < deadline)
    }

    async fn idle(&self) {
        loop {
            if self.state.lock().unwrap().active == 0 {
                return;
            }
            self.changed.notified().await;
        }
    }

    fn counts(&self) -> Counts {
        let state = self.state.lock().unwrap();
        Counts {
            unknown: state.counts.unknown + state.active,
            ..state.counts
        }
    }
}

#[derive(Debug)]
enum Settlement {
    Finished,
    HandedBack,
}

/// Held from admission until the tool lane has recorded its result. Dropping without
/// a known result leaves the call for the existing restart-cut policy to seal.
pub(crate) struct Dispatch {
    calls: Arc<Calls>,
    settled: Option<Settlement>,
}

impl Dispatch {
    /// When a provider route is lost while the daemon still accepts drain work, keep
    /// its waiter until the runner can publish the unknown result before readiness.
    pub(crate) fn waits_for_shutdown_result(&self) -> bool {
        self.calls.state.lock().unwrap().accepting
    }

    pub(crate) async fn shutdown_result(&self) -> Option<Instant> {
        let mut unanswered = self.calls.unanswered.subscribe();
        let state = unanswered
            .wait_for(|state| !matches!(state, Unanswered::Waiting))
            .await
            .ok()?;
        match *state {
            Unanswered::PublishBy(deadline) if Instant::now() < deadline => Some(deadline),
            _ => None,
        }
    }

    pub(crate) fn finished(mut self, known: bool, handed_back: bool) {
        self.settled = if handed_back {
            Some(Settlement::HandedBack)
        } else {
            known.then_some(Settlement::Finished)
        };
    }
}

impl Drop for Dispatch {
    fn drop(&mut self) {
        let mut state = self.calls.state.lock().unwrap();
        state.active -= 1;
        if !state.fenced {
            return;
        }
        match self.settled {
            Some(Settlement::Finished) => state.counts.finished += 1,
            Some(Settlement::HandedBack) => state.counts.handed_back += 1,
            None => state.counts.unknown += 1,
        }
        self.calls.changed.notify_one();
    }
}

/// The summary is logged even if the control connection closes before the deadline.
pub(crate) struct Settle {
    calls: Arc<Calls>,
    provider: Option<Arc<dyn crate::native_tools::Provider>>,
}

impl Settle {
    pub(crate) async fn until(&self, deadline: Instant) -> Counts {
        let now = Instant::now();
        // Start hand-back early enough for the provider's full answer window and for
        // the host to record the original call's reply. A shorter notice asks at once.
        let finish_by = now
            + deadline
                .saturating_duration_since(now)
                .saturating_sub(YIELD_WINDOW + YIELD_RESULT_MARGIN);
        if tokio::time::timeout_at(finish_by, self.calls.idle())
            .await
            .is_err()
        {
            let ask = async {
                if let Some(provider) = &self.provider {
                    crate::native_tools::hand_back_for_shutdown(provider, deadline).await;
                }
                std::future::pending::<()>().await;
            };
            // An answer to tool.yield isn't the result. Wait for the original call's
            // own reply to be committed, but don't wait after the notice's deadline.
            tokio::select! {
                biased;
                _ = self.calls.idle() => {},
                _ = tokio::time::timeout_at(deadline, ask) => {},
            }
        }
        self.calls.counts()
    }

    /// Answer keyed calls that still have no provider result. Their dispatch guards
    /// stay active until the host journals the answer or readiness is due.
    pub(crate) async fn publish_unknown_until(&self, deadline: Instant) {
        if Instant::now() < deadline {
            self.calls
                .unanswered
                .send_replace(Unanswered::PublishBy(deadline));
            let _ = tokio::time::timeout_at(deadline, self.calls.idle()).await;
        }
    }
}

impl Drop for Settle {
    fn drop(&mut self) {
        self.calls.unanswered.send_replace(Unanswered::Cut);
        let Counts {
            finished,
            handed_back,
            unknown,
        } = self.calls.counts();
        tracing::info!(target: "lifecycle", finished, handed_back, unknown,
            "finished settling plan tools for daemon shutdown");
    }
}

impl Runner {
    pub(crate) fn daemon_shutdown_fenced(&self) -> bool {
        self.shutdown_tools.fenced()
    }

    pub(crate) fn begin_daemon_shutdown(&self, accepting: bool) -> Option<Settle> {
        let mut state = self.shutdown_tools.state.lock().unwrap();
        if state.fenced {
            return None;
        }
        state.fenced = true;
        state.accepting = accepting;
        let running = state.active;
        drop(state);
        tracing::info!(target: "lifecycle", running, finished = 0, handed_back = 0, unknown = 0,
            "settling plan tools for daemon shutdown");
        Some(Settle {
            calls: self.shutdown_tools.clone(),
            provider: self.plan_provider(),
        })
    }

    /// Legacy hosts may call without a durable key. They have no dispatch record to
    /// write, but their provider calls share the same admission and wait set.
    pub(crate) fn admit_unkeyed_call(&self) -> Option<Dispatch> {
        self.shutdown_tools.admit()
    }
}
