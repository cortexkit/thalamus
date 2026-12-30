use super::Relay;
use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::{watch, OwnedMutexGuard};
use tokio::time::Instant;

#[derive(Default)]
pub(super) struct Questions(Mutex<HashMap<(String, String), Weak<Gate>>>);

struct Gate {
    lock: Arc<tokio::sync::Mutex<()>>,
    stopped: watch::Sender<bool>,
}

impl Default for Gate {
    fn default() -> Self {
        Self {
            lock: Default::default(),
            stopped: watch::channel(false).0,
        }
    }
}

// Keep the gate discoverable until both the account answer and its spending
// consequences have been applied. Dropping an unanswered owner frees the next ask.
pub(crate) struct Turn {
    _lock: OwnedMutexGuard<()>,
    _gate: Arc<Gate>,
}

pub(crate) enum Denied {
    Stopped,
    Deadline,
}

impl Relay {
    pub(crate) async fn card_question(
        &self,
        session: &str,
        run: &str,
        deadline: Instant,
        superseded: impl Future<Output = ()>,
    ) -> Result<Turn, Denied> {
        let gate = {
            let mut gates = self
                .card_questions
                .0
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            gates.retain(|_, gate| gate.strong_count() != 0);
            let slot = gates
                .entry((session.to_owned(), run.to_owned()))
                .or_default();
            slot.upgrade().unwrap_or_else(|| {
                let gate = Arc::new(Gate::default());
                *slot = Arc::downgrade(&gate);
                gate
            })
        };
        let lock = match gate.lock.clone().try_lock_owned() {
            Ok(lock) if !*gate.stopped.borrow() => lock,
            Ok(_) => return Err(Denied::Stopped),
            Err(_) => {
                let mut stopped = gate.stopped.subscribe();
                tokio::select! {
                    biased;
                    _ = stopped.wait_for(|stopped| *stopped) => return Err(Denied::Stopped),
                    () = superseded => return Err(Denied::Stopped),
                    result = tokio::time::timeout_at(deadline, gate.lock.clone().lock_owned()) => {
                        result.map_err(|_| Denied::Deadline)?
                    }
                }
            }
        };
        if Instant::now() >= deadline {
            return Err(Denied::Deadline);
        }
        Ok(Turn {
            _lock: lock,
            _gate: gate,
        })
    }

    pub(crate) fn stop_card_questions(&self, session: &str, run: &str) {
        let gates = self
            .card_questions
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(gate) = gates
            .get(&(session.to_owned(), run.to_owned()))
            .and_then(Weak::upgrade)
        {
            gate.stopped.send_replace(true);
        }
    }
}
