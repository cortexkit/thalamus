//! Process-local coordination. Durable reservations prevent replay after restart;
//! these flights let concurrent callers share a live answer without holding a
//! conversation lock while the provider is running.
use super::super::{Refusal, Runner};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    sync::{watch, OwnedSemaphorePermit, Semaphore},
    time::Instant,
};

pub(super) type Key = (String, String);
type Answer = Result<Value, Refusal>;
type Flights = Arc<Mutex<BTreeMap<Key, Arc<Flight>>>>;
type Pulls = Arc<Mutex<BTreeMap<Key, Pull>>>;
pub(super) const MAX_PULLS: usize = 4;
/// How long a command whose time is over is still looked for while its feed can't be read.
const LOOK_ON: Duration = Duration::from_secs(10 * 60);

pub(in crate::runner) struct Tasks {
    pub(super) runner: Weak<Runner>,
    flights: Flights,
    pulls: Pulls,
    slots: Arc<Semaphore>,
    pub(super) started_ms: u64,
}

pub(super) struct Flight {
    pub call_key: String,
    answer: watch::Sender<Option<Answer>>,
    #[cfg(any(test, feature = "test-seams"))]
    abort: Mutex<Option<tokio::task::AbortHandle>>,
}

pub(super) struct FlightGuard {
    flights: Flights,
    key: Key,
    flight: Arc<Flight>,
}

struct Pull {
    next_ms: u64,
    running: bool,
    /// When the first look at the feed failed after the command's time was over.
    missed_since: Option<Instant>,
}

pub(super) struct PullGuard {
    pulls: Pulls,
    key: Key,
    _permit: OwnedSemaphorePermit,
    keep: bool,
}

impl Tasks {
    pub(in crate::runner) fn new(runner: Weak<Runner>, started_ms: u64) -> Self {
        Self {
            runner,
            flights: Arc::default(),
            pulls: Arc::default(),
            slots: Arc::new(Semaphore::new(MAX_PULLS)),
            started_ms,
        }
    }

    pub(super) fn flight(
        &self,
        session: &str,
        invocation: &str,
        call_key: &str,
    ) -> Option<Arc<Flight>> {
        self.flights
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(session.into(), invocation.into()))
            .filter(|flight| flight.call_key == call_key)
            .cloned()
    }

    pub(super) fn reserve(
        &self,
        session: &str,
        invocation: &str,
        call_key: String,
    ) -> (Arc<Flight>, FlightGuard) {
        let flight = Arc::new(Flight {
            call_key,
            answer: watch::channel(None).0,
            #[cfg(any(test, feature = "test-seams"))]
            abort: Mutex::new(None),
        });
        let key = (session.into(), invocation.into());
        self.flights
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(key.clone(), flight.clone());
        let guard = FlightGuard {
            flights: self.flights.clone(),
            key,
            flight: flight.clone(),
        };
        (flight, guard)
    }

    /// Note that a look at the feed failed after the command's time was over, and answer
    /// whether that has gone on for long enough to give up.
    pub(super) fn missed(&self, session: &str, call_key: &str) -> bool {
        let mut pulls = self.pulls.lock().unwrap_or_else(|p| p.into_inner());
        let Some(pull) = pulls.get_mut(&(session.into(), call_key.into())) else {
            return true;
        };
        pull.missed_since.get_or_insert_with(Instant::now).elapsed() >= LOOK_ON
    }

    pub(super) fn pull(
        &self,
        session: &str,
        call_key: &str,
        now: u64,
        interval: u64,
    ) -> Option<PullGuard> {
        let key = (session.into(), call_key.into());
        let mut pulls = self.pulls.lock().unwrap_or_else(|p| p.into_inner());
        if pulls
            .get(&key)
            .is_some_and(|pull| pull.running || now < pull.next_ms)
        {
            return None;
        }
        let permit = self.slots.clone().try_acquire_owned().ok()?;
        let missed_since = pulls.get(&key).and_then(|pull| pull.missed_since);
        pulls.insert(
            key.clone(),
            Pull {
                next_ms: now.saturating_add(interval),
                running: true,
                missed_since,
            },
        );
        Some(PullGuard {
            pulls: self.pulls.clone(),
            key,
            _permit: permit,
            keep: true,
        })
    }

    pub(super) fn forget_session(&self, session: &str) {
        self.pulls
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|key, _| key.0 != session);
    }
}

impl Flight {
    pub(super) fn track(&self, task: &tokio::task::JoinHandle<()>) {
        #[cfg(any(test, feature = "test-seams"))]
        {
            *self.abort.lock().unwrap_or_else(|p| p.into_inner()) = Some(task.abort_handle());
        }
        #[cfg(not(any(test, feature = "test-seams")))]
        let _ = task;
    }

    pub(super) async fn wait(&self, deadline: tokio::time::Instant) -> Answer {
        let mut receiver = self.answer.subscribe();
        loop {
            if let Some(answer) = receiver.borrow_and_update().clone() {
                return answer;
            }
            match tokio::time::timeout_at(deadline, receiver.changed()).await {
                Ok(Ok(())) => {}
                _ => {
                    return Err(Refusal::transient(
                        "The command is still in flight; retry this invocation id.",
                    ))
                }
            }
        }
    }
}

impl FlightGuard {
    pub(super) fn finish(&self, answer: Answer) {
        self.flight.answer.send_replace(Some(answer));
    }
}

impl Drop for FlightGuard {
    fn drop(&mut self) {
        let unanswered = self.flight.answer.borrow().is_none();
        if unanswered {
            self.flight.answer.send_replace(Some(Err(Refusal::transient(
                "The command worker was interrupted; retry this invocation id.",
            ))));
        }
        let mut flights = self.flights.lock().unwrap_or_else(|p| p.into_inner());
        if flights
            .get(&self.key)
            .is_some_and(|flight| Arc::ptr_eq(flight, &self.flight))
        {
            flights.remove(&self.key);
        }
    }
}

impl PullGuard {
    pub(super) fn finished(&mut self) {
        self.keep = false;
    }
    pub(super) fn retry_at(&self, next_ms: u64) {
        if let Some(pull) = self
            .pulls
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&self.key)
        {
            pull.next_ms = next_ms;
        }
    }
}

impl Drop for PullGuard {
    fn drop(&mut self) {
        let mut pulls = self.pulls.lock().unwrap_or_else(|p| p.into_inner());
        if self.keep {
            if let Some(pull) = pulls.get_mut(&self.key) {
                pull.running = false;
            }
        } else {
            pulls.remove(&self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// However long each look takes: the provider can answer nothing for the whole time that a
    /// look may last.
    #[tokio::test(start_paused = true)]
    async fn a_feed_that_stays_unreadable_ends_a_command_after_ten_minutes() {
        for pause in [5, 10, 120] {
            let tasks = Tasks::new(Weak::new(), 0);
            let began = Instant::now();
            let mut at = 0;
            loop {
                let guard = tasks.pull("session", "command", at, 5_000).unwrap();
                let over = tasks.missed("session", "command");
                assert_eq!(over, began.elapsed() >= LOOK_ON);
                drop(guard);
                if over {
                    break;
                }
                tokio::time::advance(Duration::from_secs(pause)).await;
                at += pause * 1_000;
            }
            assert_eq!(began.elapsed(), LOOK_ON);
        }
    }
}
