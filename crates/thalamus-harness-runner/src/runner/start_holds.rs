//! Say once in the log why a waiting message doesn't start its turn.
//!
//! Most reasons pass by themselves within a moment, and every pass over the chat finds a lasting
//! one again. So a reason is written once, when it has held the turn for [`LASTING`].
use super::{host::HostState, RunRecord, Runner, SendRecord, SendState, SessionRecord};
use std::{collections::HashMap, sync::Mutex, time::Duration};
use tokio::time::Instant;

const LASTING: Duration = Duration::from_secs(5);

struct Hold {
    run: String,
    reason: &'static str,
    since: Instant,
    told: bool,
}

/// By chat, the turn that waits now.
#[derive(Default)]
pub(super) struct StartHolds(Mutex<HashMap<String, Hold>>);

impl StartHolds {
    /// This pass didn't start the turn `run` because of `reason`. Whether that was written.
    pub(super) fn held(&self, session: &str, run: &str, reason: &'static str) -> bool {
        let mut holds = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let same = |hold: &&mut Hold| hold.run == run && hold.reason == reason;
        let Some(hold) = holds.get_mut(session).filter(same) else {
            holds.insert(
                session.to_owned(),
                Hold {
                    run: run.to_owned(),
                    reason,
                    since: Instant::now(),
                    told: false,
                },
            );
            return false;
        };
        if hold.told || hold.since.elapsed() < LASTING {
            return false;
        }
        hold.told = true;
        tracing::info!(target: "runner", session, run_id = run, reason,
            "a waiting message doesn't start its turn yet");
        true
    }

    /// Nothing holds the chat's next turn any more.
    pub(super) fn passed(&self, session: &str) {
        let mut holds = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if holds.remove(session).is_some_and(|hold| hold.told) {
            tracing::info!(target: "runner", session, "the waiting message can start its turn");
        }
    }
}

impl Runner {
    /// Note what keeps this pass from offering the chat's next message to its host at all. A
    /// message that waits for the running turn needs no note.
    pub(super) fn note_start_hold(
        &self,
        reference: &str,
        session: &SessionRecord,
        runs: &[RunRecord],
        sends: &[SendRecord],
        state: HostState,
    ) {
        let starts = |send: &&SendRecord| {
            let own = |run: &RunRecord| run.run_id == send.run_id && run.send_id == send.send_id;
            send.state == SendState::Accepted
                && send.delivered.is_none()
                && runs.iter().any(|run| own(run) && run.state == "pending")
        };
        if runs.iter().any(|run| run.state == "active") {
            return;
        }
        let Some(send) = sends.iter().find(starts) else {
            return;
        };
        let reason = if session.history_intake_open || self.intake_scheduled(reference) {
            "history"
        } else if self.host_drain_phase(session).is_some() {
            "host_update"
        } else if self.held(reference) {
            "hold"
        } else {
            match state {
                HostState::Idle => return,
                HostState::Busy => "host_busy",
                HostState::Ended => "host_ended",
                HostState::Unknown => "host_unknown",
            }
        };
        self.start_holds.held(reference, &send.run_id, reason);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn only_a_reason_that_lasts_is_written_and_only_once() {
        let holds = StartHolds::default();
        assert!(!holds.held("chat", "one", "history"));
        tokio::time::advance(LASTING).await;
        assert!(!holds.held("chat", "one", "folder"), "another reason");
        tokio::time::advance(LASTING).await;
        assert!(holds.held("chat", "one", "folder"));
        tokio::time::advance(LASTING).await;
        assert!(!holds.held("chat", "one", "folder"), "written before");
        holds.passed("chat");
        assert!(!holds.held("chat", "one", "folder"), "it starts anew");
    }
}
