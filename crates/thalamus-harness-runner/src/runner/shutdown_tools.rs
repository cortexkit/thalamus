//! Admission and settlement of plan tools during a daemon-wide shutdown, and of one
//! session's plan tools before its host is stopped to be replaced.

use super::Runner;
use std::{
    collections::HashMap,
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
pub const UNKNOWN_JOURNAL_WINDOW: Duration = Duration::from_secs(2);
pub const SHUTDOWN_TEARDOWN_RESERVE: Duration = Duration::from_secs(6);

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
pub struct Counts {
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
    /// When each running call was admitted, by the session that made it.
    running: HashMap<String, Vec<Instant>>,
}

#[derive(Default)]
pub(super) struct Calls {
    state: Mutex<State>,
    changed: Notify,
    unanswered: watch::Sender<Unanswered>,
    /// Whether the module is stopping, so a call that still waits for its provider must
    /// not be sent any more.
    leaving: watch::Sender<bool>,
    /// Sessions whose host is about to be stopped, by reference, with the time until which
    /// that host can still record an answer. They start no call.
    stopping: watch::Sender<HashMap<String, Instant>>,
}

impl Calls {
    /// Take a place in the drain's wait set, or refuse to dispatch. The caller does
    /// this inside the write that records a keyed dispatch, before inserting the call.
    /// `session` is the calling session's reference; a call without one belongs to a host
    /// that records no calls.
    pub(super) fn admit(self: &Arc<Self>, session: Option<&str>) -> Option<Dispatch> {
        let mut state = self.state.lock().unwrap();
        if state.fenced
            || session.is_some_and(|session| self.stopping.borrow().contains_key(session))
        {
            return None;
        }
        state.active += 1;
        let began = Instant::now();
        if let Some(session) = session {
            state
                .running
                .entry(session.to_owned())
                .or_default()
                .push(began);
        }
        Some(Dispatch {
            calls: self.clone(),
            session: session.map(str::to_owned),
            began,
            settled: None,
        })
    }

    /// Since when the longest running call of `session` is out.
    pub(super) fn oldest_call(&self, session: &str) -> Option<Instant> {
        let state = self.state.lock().unwrap();
        state.running.get(session)?.iter().min().copied()
    }

    /// Refuse session `session`'s new calls, and answer those still waiting as unknown,
    /// until the returned guard is dropped. Their host has until `deadline` to record the
    /// answers.
    pub(super) fn stop_session(self: &Arc<Self>, session: &str, deadline: Instant) -> StoppedCalls {
        self.stopping.send_modify(|stopping| {
            stopping.insert(session.to_owned(), deadline);
        });
        StoppedCalls {
            calls: self.clone(),
            session: session.to_owned(),
        }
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

/// A session that starts no call for now ([`Calls::stop_session`]).
#[must_use]
pub(super) struct StoppedCalls {
    calls: Arc<Calls>,
    session: String,
}

impl Drop for StoppedCalls {
    fn drop(&mut self) {
        self.calls
            .stopping
            .send_if_modified(|stopping| stopping.remove(&self.session).is_some());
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
    session: Option<String>,
    began: Instant,
    settled: Option<Settlement>,
}

impl Dispatch {
    /// When a provider route is lost while the daemon still accepts drain work, keep
    /// its waiter until the runner can publish the unknown result before readiness.
    pub(crate) fn waits_for_shutdown_result(&self) -> bool {
        self.calls.state.lock().unwrap().accepting
    }

    /// Until a call that hasn't been sent yet must not be sent, because the module or the
    /// call's host is stopping.
    pub(crate) async fn sends_end(&self) {
        let mut leaving = self.calls.leaving.subscribe();
        tokio::select! {
            _ = leaving.wait_for(|leaving| *leaving) => {}
            _ = self.host_stop_result() => {}
        }
    }

    /// Wait until this call must be answered as unknown because its host is about to end,
    /// and return the time until which that host can still record the answer.
    pub(crate) async fn shutdown_result(&self) -> Option<Instant> {
        tokio::select! {
            deadline = self.daemon_shutdown_result() => deadline,
            deadline = self.host_stop_result() => Some(deadline),
        }
    }

    async fn host_stop_result(&self) -> Instant {
        let Some(session) = &self.session else {
            return std::future::pending().await;
        };
        let mut stopping = self.calls.stopping.subscribe();
        let deadline = stopping
            .wait_for(|stopping| stopping.contains_key(session))
            .await
            .ok()
            .and_then(|stopping| stopping.get(session).copied());
        match deadline {
            Some(deadline) => deadline,
            None => std::future::pending().await,
        }
    }

    async fn daemon_shutdown_result(&self) -> Option<Instant> {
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
        if let Some(session) = &self.session {
            if let Some(calls) = state.running.get_mut(session) {
                if let Some(at) = calls.iter().position(|began| *began == self.began) {
                    calls.swap_remove(at);
                }
                if calls.is_empty() {
                    state.running.remove(session);
                }
            }
        }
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
pub struct Settle {
    calls: Arc<Calls>,
    provider: Option<Arc<dyn crate::native_tools::Provider>>,
}

impl Settle {
    pub async fn until(&self, deadline: Instant) -> Counts {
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
    pub async fn publish_unknown_until(&self, deadline: Instant) {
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
    pub fn daemon_shutdown_fenced(&self) -> bool {
        self.shutdown_tools.fenced()
    }

    /// The module is stopping: end the wait of every call that hasn't been sent, as a call
    /// that never ran. The next module can't take such a call up, because nothing in its
    /// record says that its provider never got it.
    pub fn stop_waiting_for_providers(&self) {
        self.shutdown_tools.leaving.send_replace(true);
    }

    pub fn begin_daemon_shutdown(&self, accepting: bool) -> Option<Settle> {
        let mut state = self.shutdown_tools.state.lock().unwrap();
        if state.fenced {
            return None;
        }
        state.fenced = true;
        state.accepting = accepting;
        let running = state.active;
        drop(state);
        self.stop_waiting_for_providers();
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
        self.shutdown_tools.admit(None)
    }
}
