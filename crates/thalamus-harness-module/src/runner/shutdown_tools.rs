//! Admission and settlement of plan tools during a daemon-wide shutdown.

use super::Runner;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::Notify, time::Instant};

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
    active: usize,
    counts: Counts,
}

#[derive(Default)]
pub(super) struct Calls {
    state: Mutex<State>,
    changed: Notify,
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
        const YIELD_MARGIN: Duration = Duration::from_millis(500);
        let now = Instant::now();
        let finish_by = now
            + deadline
                .saturating_duration_since(now)
                .saturating_sub(YIELD_MARGIN);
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
}

impl Drop for Settle {
    fn drop(&mut self) {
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

    pub(crate) fn begin_daemon_shutdown(&self) -> Option<Settle> {
        let mut state = self.shutdown_tools.state.lock().unwrap();
        if state.fenced {
            return None;
        }
        state.fenced = true;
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
