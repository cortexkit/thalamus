//! What the session keeps of each prompt it handed to Claude Code.
use super::*;

/// One prompt handed to a session's process, as far as its stdout told.
pub(super) struct Prompt {
    pub(super) progress: Progress,
    /// The stdin attempt has not returned yet. A process exit cannot settle the
    /// prompt before that return records any checked no-write proof in the ledger.
    pub(super) writing: bool,
    /// The process the prompt was written to, by start count.
    pub(super) generation: u64,
    /// How the turn that took the prompt ended, and that turn's number.
    pub(super) ending: Option<(u64, TurnEnding)>,
    /// When it got its ending: an ended prompt is kept a while for the runner to ask
    /// about, then forgotten ([`ENDED_PROMPT_KEPT`]).
    pub(super) ended_at: Option<Instant>,
    /// Written as a steer into the session's open run ([`State::steer_open`]).
    pub(super) steer: bool,
    /// A steer that Claude Code still held queued when the run's turn was stopped: it no
    /// longer belongs to that run, and Claude Code starts a turn of its own for it, which
    /// the runner records as a run of its own ([`State::release_untaken_steers`]).
    pub(super) released: bool,
    /// The turn whose stop found this prompt still queued, steer or not.
    pub(super) queued_at_stop: Option<u64>,
    /// Its place among the prompts written to the session, oldest first.
    pub(super) seq: u64,
    /// Every prompt Claude Code took into one turn together with this one, this one
    /// included, when it took more than one ([`State::opening`]). Claude Code 2.1.318
    /// writes such prompts as one user row, under the uuid of one of them.
    pub(super) taken_with: Option<Arc<[String]>>,
}

impl Prompt {
    pub(super) fn queued(generation: u64) -> Self {
        Self {
            progress: Progress::Queued,
            writing: false,
            generation,
            ending: None,
            ended_at: None,
            steer: false,
            released: false,
            queued_at_stop: None,
            seq: 0,
            taken_with: None,
        }
    }

    pub(super) fn end(&mut self, turn: u64, ending: TurnEnding) {
        self.ending = Some((turn, ending));
        self.ended_at = Some(Instant::now());
    }

    pub(super) fn unreadable_ending(&self, state: &State) -> Option<TurnEnding> {
        let (turn, _) = self.ending.as_ref()?;
        // A failed pass cannot advance `stored_through`. Once Claude Code has stopped
        // writing this turn and its rows had time to arrive, report the failure rather
        // than wait for a successful pass the damaged journal may never allow.
        (state.stuck
            && !state.busy
            && !self.writing
            && *turn > state.stored_through
            && self.ended_at.is_some_and(|at| at.elapsed() >= SETTLE))
        .then(|| {
            TurnEnding::Failed(Box::new(
                cortexkit_role_llm_runner::run::RunError::new(
                    "runner",
                    "the session's request journal could not be read",
                    "step_refused",
                )
                .with_reason(UNREADABLE),
            ))
        })
    }
}
