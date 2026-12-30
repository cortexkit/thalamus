pub use super::Runner;
use crate::routing::{AccountPause, AccountWaitCauses};
use cortexkit_role_llm_runner::{
    awaits::{AwaitParty, RunAwaits},
    run::RunReason,
};
use std::collections::BTreeMap;

#[cfg(any(test, feature = "test-seams"))]
pub mod tests;
#[derive(Clone, Debug, PartialEq)]
pub struct RetryScheduled {
    pub when: RetryTime,
    pub attempt: u32,
    pub reason: RunReason,
    /// The failed attempt's HTTP status when the source reports one.
    pub status: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum RetryTime {
    At(u64),
    After(u64),
}

pub enum RetryEvent {
    Scheduled(RetryScheduled),
    Cleared,
}

impl RetryScheduled {
    pub fn reason(status: Option<u64>, category: Option<&str>) -> RunReason {
        match (status, category) {
            (Some(429), _) => RunReason::RateLimited,
            (Some(503 | 529), _) => RunReason::ServerBusy,
            (_, Some("rate_limit")) => RunReason::RateLimited,
            (_, Some("overloaded")) => RunReason::ServerBusy,
            _ => RunReason::ProviderRetry,
        }
    }

    fn awaits(self, now: u64) -> Option<RunAwaits> {
        let next = match self.when {
            RetryTime::At(at) => at,
            RetryTime::After(delay) => now.checked_add(delay)?,
        };
        if next.saturating_sub(now) < 1_000 || self.attempt == 0 {
            return None;
        }
        let mut wait = RunAwaits::new(AwaitParty::Runner, now);
        wait.reason = Some(self.reason);
        wait.next_ms = Some(next);
        wait.attempt = Some(self.attempt);
        Some(wait)
    }
}

#[derive(Default)]
pub(super) struct WaitSources {
    /// A wait on routing: a capacity pause, or a wait for routing to answer at all.
    account: Option<AccountPause>,
    account_causes: AccountWaitCauses,
    retry: Option<RunAwaits>,
    retry_status: Option<u64>,
    /// A wait for the compaction provider's view, once it has lasted a second.
    ride: Option<RunAwaits>,
}

pub(super) type RunWaits = BTreeMap<String, BTreeMap<String, WaitSources>>;

impl WaitSources {
    pub(super) fn account_causes(&self) -> &AccountWaitCauses {
        &self.account_causes
    }

    pub(super) fn visible_retry_status(&self) -> Option<u64> {
        (self.account.is_none() && self.retry.is_some())
            .then_some(self.retry_status)
            .flatten()
    }

    /// Whether the run reads `paused`, and the wait its status shows. A wait on routing
    /// hides a host retry while it lasts: the held request hasn't gone to the provider.
    pub(super) fn visible(&self, now: u64) -> (bool, Option<RunAwaits>) {
        match self.account {
            Some(pause) => (pause.pauses_run(), Some(pause.awaits(now))),
            None => (
                false,
                self.retry.as_ref().or(self.ride.as_ref()).map(|wait| {
                    let mut wait = wait.clone();
                    wait.next_ms = wait.next_ms.filter(|&next| next > now);
                    wait
                }),
            ),
        }
    }
}

#[cfg(any(test, feature = "test-seams"))]
#[test]
fn overdue_host_retry_stays_visible_without_a_next_time() {
    let sources = WaitSources {
        retry: RetryScheduled {
            when: RetryTime::At(2_000),
            attempt: 2,
            reason: RunReason::ProviderRetry,
            status: None,
        }
        .awaits(1_000),
        ..WaitSources::default()
    };
    assert_eq!(sources.visible(1_999).1.unwrap().next_ms, Some(2_000));
    let (paused, waiting) = sources.visible(2_001);
    let waiting = waiting.expect("the host has not confirmed the retry resumed");
    assert!(!paused);
    assert_eq!(waiting.reason, Some(RunReason::ProviderRetry));
    assert_eq!(waiting.attempt, Some(2));
    assert_eq!(waiting.next_ms, None);
}

impl Runner {
    pub fn observe_retry(&self, session: &str, event: RetryEvent) {
        match event {
            RetryEvent::Scheduled(retry) => self.host_retry_scheduled(session, retry),
            RetryEvent::Cleared => self.host_retry_cleared(session),
        }
    }

    /// The run's wait on routing, its host or its compaction provider, and whether the run
    /// is paused for it. What readers are told of the run is [`Runner::live_run`].
    pub(super) fn run_wait(&self, session: &str, run: &str) -> (bool, Option<RunAwaits>) {
        self.run_waits
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session)
            .and_then(|runs| runs.get(run))
            .map_or((false, None), |sources| sources.visible(self.now()))
    }

    pub(crate) fn capacity_status(
        &self,
        session: &str,
        run: &str,
        pause: Option<AccountPause>,
        causes: AccountWaitCauses,
    ) {
        let mut waits = self.run_waits.lock().unwrap_or_else(|p| p.into_inner());
        self.change_run_wait(&mut waits, session, run, |sources, _| {
            sources.account = pause;
            sources.account_causes = causes;
        });
    }

    pub fn host_retry_scheduled(&self, session: &str, retry: RetryScheduled) {
        let mut waits = self.run_waits.lock().unwrap_or_else(|p| p.into_inner());
        // Check the run while holding the same lock used to clear waits after its end
        // commits. A late host event cannot put a wait back on a finished run.
        let Ok(Some(run)) = self.admitted_run(session) else {
            return;
        };
        if run.reminded.is_some() && retry.clone().awaits(self.now()).is_some() {
            drop(waits);
            match self.schedule_reminder_retry_stop(session, &run.run_id) {
                Ok(true) => {
                    self.wake.notify_one();
                    return;
                }
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(target: "runner", session, %error, "could not record the reminder's retry stop");
                    return;
                }
            }
            waits = self.run_waits.lock().unwrap_or_else(|p| p.into_inner());
            if !self
                .admitted_run(session)
                .is_ok_and(|current| current.is_some_and(|current| current.run_id == run.run_id))
            {
                return;
            }
        }
        self.change_run_wait(&mut waits, session, &run.run_id, |sources, now| {
            sources.retry_status = retry.status;
            sources.retry = retry.awaits(now);
        });
    }

    /// The host's retry went ahead: no run of the session waits on it any longer. A host
    /// runs one model step at a time per session, so its next step is the retry itself,
    /// whichever reply it writes into. (OpenCode retries a step that already stored output
    /// under a new assistant message.)
    pub fn host_retry_cleared(&self, session: &str) {
        let mut waits = self.run_waits.lock().unwrap_or_else(|p| p.into_inner());
        let retrying: Vec<String> = waits.get(session).map_or_else(Vec::new, |runs| {
            runs.iter()
                .filter(|(_, sources)| sources.retry.is_some())
                .map(|(run, _)| run.clone())
                .collect()
        });
        for run in retrying {
            self.change_run_wait(&mut waits, session, &run, |sources, _| sources.retry = None);
        }
    }

    /// The step in flight began or ended a reported wait for its compaction provider's
    /// view. Answers whether a run of the session is concerned.
    pub(super) fn ride_wait_changed(&self, session: &str, wait: Option<RunAwaits>) -> bool {
        {
            let mut waits = self.run_waits.lock().unwrap_or_else(|p| p.into_inner());
            let run = if wait.is_some() {
                self.admitted_run(session)
                    .ok()
                    .flatten()
                    .map(|run| run.run_id)
            } else {
                waits.get(session).and_then(|runs| {
                    runs.iter()
                        .find(|(_, sources)| sources.ride.is_some())
                        .map(|(run, _)| run.clone())
                })
            };
            let Some(run) = run else {
                return false;
            };
            self.change_run_wait(&mut waits, session, &run, |sources, _| sources.ride = wait);
        }
        self.log_live_status(session);
        true
    }

    pub(super) fn finish_run_wait(&self, session: &str, run: &str) {
        let mut waits = self.run_waits.lock().unwrap_or_else(|p| p.into_inner());
        if waits
            .get(session)
            .is_some_and(|runs| runs.contains_key(run))
        {
            self.change_run_wait(&mut waits, session, run, |sources, _| {
                *sources = WaitSources::default();
            });
        }
    }

    fn change_run_wait(
        &self,
        waits: &mut RunWaits,
        session: &str,
        run: &str,
        change: impl FnOnce(&mut WaitSources, u64),
    ) {
        let runs = waits.entry(session.to_owned()).or_default();
        let sources = runs.entry(run.to_owned()).or_default();
        let now = self.now();
        let before = sources.visible(now);
        change(sources, now);
        let after = sources.visible(now);
        if after.1.is_none() {
            runs.remove(run);
            if runs.is_empty() {
                waits.remove(session);
            }
        }
        if before != after {
            self.publish_wait_status(session, after.1);
        }
    }
}
