//! A gateway keeps its program's request open for a while when nobody can check the spending
//! limits, so that a short outage doesn't end the step and start the program again.
//!
//! The run is paused in the store all the same, and its question is repeated on the pause's own
//! schedule. When the answer allows the step while its request is still open, that request goes
//! on: the run needs no resume prompt.

use super::*;
use std::{collections::BTreeMap, sync::Mutex, sync::Weak};
use tokio::sync::Notify;

const KEPT_FOR: Duration = Duration::from_secs(20);
/// Not every way out of the pause wakes a kept request, a stop of the run for example.
const LOOK_AGAIN: Duration = Duration::from_secs(1);

/// How many requests are open for each paused run. Read and changed only in a write to the
/// session's store, so an allowance and the end of a wait can't miss each other.
#[derive(Default)]
pub(in crate::runner) struct HeldSteps {
    runs: Mutex<BTreeMap<String, usize>>,
    changed: Notify,
}

impl HeldSteps {
    pub(in crate::runner) fn holds(&self, run_id: &str) -> bool {
        self.runs().contains_key(run_id)
    }

    pub(in crate::runner) fn wake(&self) {
        self.changed.notify_waiters();
    }

    fn runs(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, usize>> {
        self.runs.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn remove(&self, run_id: &str) {
        let mut runs = self.runs();
        if let Some(open) = runs.get_mut(run_id) {
            *open -= 1;
            if *open == 0 {
                runs.remove(run_id);
            }
        }
    }
}

/// One open request. The program can close it at any moment, which drops this.
struct HeldStep {
    runner: Weak<Runner>,
    session: String,
    run_id: String,
    left: bool,
}

impl Drop for HeldStep {
    fn drop(&mut self) {
        if self.left {
            return;
        }
        let Some(runner) = self.runner.upgrade() else {
            return;
        };
        let (session, run_id) = (
            std::mem::take(&mut self.session),
            std::mem::take(&mut self.run_id),
        );
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                if let Err(error) = runner.held_step_was_closed(&session, &run_id) {
                    tracing::warn!(target: "budget", session, %error,
                        "could not record that a paused step's request was closed");
                }
            });
        }
    }
}

fn is_unchecked(run: &RunRecord) -> bool {
    !run.terminal()
        && !run.cancel_requested
        && run
            .restart
            .as_ref()
            .is_some_and(|restart| restart.unchecked_spend().is_some())
}

impl Runner {
    /// Keep the request of a run that is paused because nobody can check the spending limits.
    /// `true` when that pause is over and the request's check is worth another try, `false`
    /// when the request has to end.
    pub(in crate::runner) async fn hold_unchecked_step(&self, session: &str, run_id: &str) -> bool {
        let until = Instant::now() + KEPT_FOR;
        let steps = &self.held_steps;
        let entered = self.store.write(session, |tx| {
            let paused = tx
                .run_state::<RunRecord>(run_id)?
                .is_some_and(|run| is_unchecked(&run));
            if paused {
                *steps.runs().entry(run_id.to_owned()).or_default() += 1;
            }
            Ok(paused)
        });
        match entered {
            Ok(true) => {}
            Ok(false) => return false,
            Err(error) => {
                tracing::warn!(target: "budget", session, %error, "could not keep a paused step's request");
                return false;
            }
        }
        let mut held = HeldStep {
            runner: self.self_ref.clone(),
            session: session.to_owned(),
            run_id: run_id.to_owned(),
            left: false,
        };
        loop {
            let tick = (Instant::now() + LOOK_AGAIN).min(until);
            let _ = timeout_at(tick, steps.changed.notified()).await;
            let paused = self
                .store
                .read(session, |tx| tx.run_state::<RunRecord>(run_id))
                .is_ok_and(|run| run.is_some_and(|run| is_unchecked(&run)));
            if !paused || Instant::now() >= until {
                break;
            }
        }
        let over = self.store.write(session, |tx| {
            steps.remove(run_id);
            Ok(!tx
                .run_state::<RunRecord>(run_id)?
                .is_some_and(|run| is_unchecked(&run)))
        });
        // A write that failed may have left the request counted, which the drop puts right.
        held.left = over.is_ok();
        over.unwrap_or(false)
    }

    /// The program closed a kept request. When the step was allowed for that request just
    /// before, nobody sends it any more, so the run is resumed like after any other pause.
    fn held_step_was_closed(&self, session: &str, run_id: &str) -> Result<(), Error> {
        let now = self.now();
        let resumes = self.store.write(session, |tx| {
            self.held_steps.remove(run_id);
            if self.held_steps.holds(run_id) {
                return Ok(false);
            }
            let Some(mut run) = tx
                .run_state::<RunRecord>(run_id)?
                .filter(|run| !run.terminal() && !run.cancel_requested)
            else {
                return Ok(false);
            };
            let taken_back = run
                .restart
                .as_mut()
                .is_some_and(|restart| restart.take_back_held_step(now));
            if taken_back {
                tx.put_run_state(run_id, &run)?;
            }
            Ok(taken_back)
        })?;
        if resumes {
            self.store.written.mark(session);
            self.wake.notify_one();
        }
        Ok(())
    }
}
