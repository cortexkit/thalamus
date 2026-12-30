//! What a restart of this module waits for.
//!
//! The daemon announces a restart and goes on serving the module for a while (an accepting
//! drain). OpenCode 2 and Pi outlive the restart and go on working. Claude Code and Antigravity
//! end with it, so their chats start no further step meanwhile: the gateway holds the next model
//! request ([`Runner::hold_before_restart`]). Once each of their running turns has reached that
//! point, nothing of theirs is cut in the middle: no reply is paid for twice, and every tool
//! result is in the program's own journal. The next module then repeats the held request, as it
//! repeats any step that a restart cut.

use super::{Error, Runner, SessionRecord};
use cortexkit_role_llm_runner::run::RunReason;
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

/// How often the running turns are looked at while a restart waits.
const LOOK: Duration = Duration::from_millis(250);

#[derive(Default)]
pub(super) struct RestartPause {
    on: watch::Sender<bool>,
    /// The chats whose next model request is held, with how many requests of each.
    held: Mutex<BTreeMap<String, usize>>,
}

impl RestartPause {
    fn held(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, usize>> {
        self.held.lock().unwrap_or_else(|p| p.into_inner())
    }
}

/// A held request. The agent can give up on it, and the chat then isn't held any more.
struct Held<'a> {
    pause: &'a RestartPause,
    session: &'a str,
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        let mut held = self.pause.held();
        if let Some(requests) = held.get_mut(self.session) {
            *requests -= 1;
            if *requests == 0 {
                held.remove(self.session);
            }
        }
    }
}

/// A step that a restart waits for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenStep {
    pub session: String,
    /// A person or an agent talks in the chat; otherwise some module started the work.
    pub chat: bool,
    /// A tool call is out; otherwise the model answers.
    pub tool: bool,
    pub since_ms: u64,
}

/// Chats whose calls were handed back. They start no other call until this is dropped.
#[must_use]
pub struct HandedBack {
    _stopped: Vec<super::shutdown_tools::StoppedCalls>,
}

impl Runner {
    /// From now on no chat of a program that ends with this module starts another step.
    pub fn begin_restart_pause(&self) {
        self.restart_pause.on.send_replace(true);
    }

    /// Called by a gateway with a main model request of `session_ref` that has not been sent.
    /// Returns at once unless a restart waits, and otherwise not before this module ends.
    pub async fn hold_before_restart(&self, session_ref: &str) {
        let mut on = self.restart_pause.on.subscribe();
        if !*on.borrow_and_update() {
            return;
        }
        *self
            .restart_pause
            .held()
            .entry(session_ref.to_owned())
            .or_default() += 1;
        let _held = Held {
            pause: &self.restart_pause,
            session: session_ref,
        };
        tracing::info!(target: "lifecycle", session = session_ref,
            "the chat's next step waits for the restart");
        let _ = on.wait_for(|on| !*on).await;
    }

    /// Wait until no turn of a program that ends with this module is inside a step, at most
    /// until `limit`. `report` gets the open steps, oldest first, whenever they change. Answers
    /// the steps that were still open at the limit.
    pub async fn finish_open_steps(
        &self,
        limit: Instant,
        mut report: impl FnMut(&[OpenStep]),
    ) -> Vec<OpenStep> {
        let mut told: Option<Vec<OpenStep>> = None;
        loop {
            let open = self.open_steps().unwrap_or_else(|error| {
                tracing::warn!(target: "lifecycle", %error,
                    "the running steps couldn't be read before a restart; it doesn't wait for them");
                Vec::new()
            });
            let same = told.as_ref().is_some_and(|told| {
                let key = |step: &OpenStep| (step.session.clone(), step.tool);
                told.iter().map(key).eq(open.iter().map(key))
            });
            if !same {
                report(&open);
                told = Some(open.clone());
            }
            if open.is_empty() || Instant::now() >= limit {
                return open;
            }
            tokio::time::sleep(LOOK).await;
        }
    }

    /// Give the tool calls of `steps` a result their program can store before it is stopped:
    /// a command goes on in the background, and its result reaches the chat later.
    pub async fn hand_back_open_calls(&self, steps: &[OpenStep]) -> HandedBack {
        let calls = steps.iter().filter(|step| step.tool);
        let calls = calls.map(|step| self.settle_calls_before_stop(&step.session));
        HandedBack {
            _stopped: futures_util::future::join_all(calls).await,
        }
    }

    fn run_handed_over(&self, reference: &str, run: &super::read::RunMeta) -> Result<bool, Error> {
        let send: Option<super::SendRecord> =
            self.store.read(reference, |tx| tx.send(&run.send_id))?;
        Ok(send.is_some_and(|send| self.handed(&send)))
    }

    /// The steps that would be cut if this module ended now, oldest first.
    pub fn open_steps(&self) -> Result<Vec<OpenStep>, Error> {
        let now = self.now();
        let mut steps = Vec::new();
        for reference in self.store.outstanding_turn_session_refs()? {
            if self.restart_pause.held().contains_key(&reference) {
                continue;
            }
            let Some((session, runs)) = self.store.snapshot(&reference, |tx| {
                let Some(session) = tx.session::<SessionRecord>()? else {
                    return Ok(None);
                };
                let runs = tx.live_runs_on::<super::read::RunMeta>(&session.lineage)?;
                Ok(Some((session, runs)))
            })?
            else {
                continue;
            };
            if !self
                .host_for(&session)
                .is_ok_and(|host| host.ends_with_module())
            {
                continue;
            }
            let mut inside = false;
            for run in &runs {
                // A pending run counts from the hand-over of its message on: a program that is
                // stopped before it stores the message leaves its delivery unknown.
                let begun = run.state == "active" || self.run_handed_over(&reference, run)?;
                inside |= begun && in_a_step(&self.live_run(&reference, run)?);
            }
            if !inside {
                continue;
            }
            let call = self.shutdown_tools.oldest_call(&reference);
            steps.push(OpenStep {
                chat: session.head_scope,
                tool: call.is_some(),
                since_ms: match call {
                    Some(began) => began.elapsed().as_millis() as u64,
                    None => now.saturating_sub(session.last_activity),
                },
                session: reference,
            });
        }
        steps.sort_by_key(|step| std::cmp::Reverse(step.since_ms));
        Ok(steps)
    }
}

/// Whether the run would lose something now: its model answers, or a tool of it runs. A run that
/// waits for an account, a limit, a card or a person loses nothing. A call that its provider
/// holds is one that runs.
fn in_a_step(live: &super::live_waits::LiveRun) -> bool {
    let waits = live.awaits.as_ref();
    !live.paused && waits.is_none_or(|wait| wait.reason == Some(RunReason::ToolHeld))
}

#[cfg(test)]
mod tests;
