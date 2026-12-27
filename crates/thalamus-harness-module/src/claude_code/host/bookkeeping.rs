use super::*;

impl State {
    pub(super) fn process_ending(&self) -> TurnEnding {
        match &self.policy_refusal {
            Some(why) => policy_ending(why),
            None => TurnEnding::HostExited,
        }
    }
    /// Register a prompt written, or about to be written, to the process started
    /// `generation`-th. A prompt for a process that already exited can never be taken,
    /// so it ends at once, as the exit ended the prompts that process held. Prompts that
    /// ended long ago are forgotten here.
    pub(super) fn register(&mut self, uuid: String, generation: u64) {
        self.forget_ended(Instant::now());
        let mut prompt = Prompt::queued(generation);
        self.written += 1;
        prompt.seq = self.written;
        if generation != self.generation || !self.alive {
            let ending = if generation == self.generation {
                self.process_ending()
            } else {
                TurnEnding::HostExited
            };
            prompt.end(self.turns, ending);
        }
        self.prompts.insert(uuid, prompt);
    }

    /// [`Self::register`] for a steer written into the session's open run.
    pub(super) fn register_steer(&mut self, uuid: String, generation: u64) {
        self.register(uuid.clone(), generation);
        if let Some(prompt) = self.prompts.get_mut(&uuid) {
            prompt.steer = true;
        }
    }

    /// A steer handed to the running process that no turn has ended yet. Claude Code takes
    /// a stdin message written while a turn runs at that turn's next model request; when
    /// the turn's last request was already on its way, it ends the turn with its `result`
    /// and then runs one more turn for the message (`command_lifecycle` reports it
    /// `queued` until that turn takes it). That turn is part of the run the steer joined,
    /// so until it ends the session counts as busy and the run stays open.
    pub(super) fn steer_open(&self) -> bool {
        self.alive
            && self.prompts.values().any(|prompt| {
                prompt.steer && prompt.generation == self.generation && prompt.ending.is_none()
            })
    }

    /// A turn of the process started `generation`-th was stopped (Claude Code's interrupt).
    /// Claude Code then starts a turn of its own for every stdin message it still holds
    /// queued, rather than dropping it. A steer it had already taken in, which its
    /// `command_lifecycle` reported `started` before the stopped turn's `result`, was part
    /// of the stopped turn and ends with it. One still `queued` was never part of that turn:
    /// it is released from the stopped run, so the run ends at once, and the turn Claude
    /// Code runs for it is told as the turn of an ordinary prompt. Every prompt still
    /// queued at the stop, steer or not, is noted with the stopped turn: Claude Code takes
    /// all of them into its next turn together ([`State::opening`]).
    pub(super) fn release_untaken_steers(&mut self, generation: u64) {
        let turn = self.turns;
        for prompt in self.prompts.values_mut() {
            if prompt.generation == generation
                && prompt.progress == Progress::Queued
                && prompt.ending.is_none()
            {
                prompt.queued_at_stop = Some(turn);
                if prompt.steer {
                    prompt.steer = false;
                    prompt.released = true;
                }
            }
        }
    }

    /// Claude Code took the prompt `uuid` in (`command_lifecycle` `started`). One taken
    /// while no turn runs opens the next turn with the others taken since the last turn
    /// ended; one taken while a turn runs joins that turn at its next request.
    pub(super) fn took_in(&mut self, uuid: String) {
        if !self.busy {
            self.opening.push(uuid);
        }
    }

    /// A turn opened (`system/init`): it took in the prompts reported `started` since the
    /// last turn ended. Claude Code 2.1.318 merges several such prompts into one user row,
    /// under the uuid of one of them, so each learns who it was taken in with.
    pub(super) fn opened(&mut self) {
        let opening = std::mem::take(&mut self.opening);
        if opening.len() > 1 {
            let group: Arc<[String]> = opening.into();
            for uuid in group.iter() {
                if let Some(prompt) = self.prompts.get_mut(uuid) {
                    prompt.taken_with = Some(group.clone());
                }
            }
        }
        self.busy = true;
    }

    /// Forget the prompts that ended [`ENDED_PROMPT_KEPT`] or longer before `now`.
    pub(super) fn forget_ended(&mut self, now: Instant) {
        self.prompts.retain(|_, prompt| {
            prompt
                .ended_at
                .is_none_or(|at| now.saturating_duration_since(at) < ENDED_PROMPT_KEPT)
        });
    }

    /// The process started `generation`-th exited: the turn it ran ended without its
    /// answer, and every prompt it was handed and hadn't finished ends with it, the ones
    /// still waiting their turn included. Claude Code never wrote those, so none is sent
    /// again; the runner ends their run, and its owner decides what to send next. Answers
    /// the steers the process never took in ([`ClaudeCodeHost::exited`] settles them).
    pub(super) fn exited(&mut self, generation: u64) -> Vec<String> {
        if self.generation != generation {
            return Vec::new();
        }
        self.alive = false;
        self.busy = false;
        self.interrupt_pending = false;
        self.interrupt_requested = false;
        self.opening.clear();
        self.turns += 1;
        let turn = self.turns;
        let ending = self.process_ending();
        let mut untaken = Vec::new();
        for (uuid, prompt) in self.prompts.iter_mut() {
            if prompt.generation == generation
                && matches!(prompt.progress, Progress::Queued | Progress::Started)
                && prompt.ending.is_none()
            {
                if prompt.progress == Progress::Queued && (prompt.steer || prompt.released) {
                    untaken.push(uuid.clone());
                }
                prompt.end(turn, ending.clone());
            }
        }
        self.last_end = Some(TurnEnd {
            turn,
            at: Instant::now(),
            completed: false,
            interrupted: false,
            exited: true,
        });
        self.settle_until = Some(Instant::now() + SETTLE);
        untaken
    }

    /// A whole pass, begun after `turns` turns had ended, handed the runner every row the
    /// file held, the newest answer among them as `pass` tells. The rows of those turns
    /// now count as stored, unless the newest one's rows may still be coming: the answer
    /// of a turn that completed, which Claude Code can write a moment after its `result`,
    /// or, when the next turn already runs, any answer its request doesn't carry yet;
    /// or the rows of a process that exited less than [`SETTLE`] ago. None waits longer
    /// than [`SETTLE`]. True when the stored turns grew.
    pub(super) fn stored(&mut self, turns: u64, pass: Pass, now: Instant) -> bool {
        if turns <= self.stored_through {
            return false;
        }
        if let Some(end) = self.last_end.filter(|end| end.turn == turns) {
            let settled = now.saturating_duration_since(end.at) >= SETTLE;
            let answer_due = (end.completed || pass.busy) && !pass.taken;
            // Claude Code says a turn was stopped before it writes that to the file, with
            // what it had of the answer.
            let stop_due = end.interrupted && !pass.stop_written;
            if !settled && (answer_due || stop_due || end.exited) {
                return false;
            }
        }
        self.stored_through = turns;
        true
    }
}

/// What one stdout event of the process started `generation`-th says about the session.
pub(super) fn apply(state: &mut State, generation: u64, event: Event) {
    if state.generation != generation {
        return;
    }
    match event {
        Event::TurnStarted => state.opened(),
        Event::TurnEnded(mut ending) => {
            if let Some(why) = &state.policy_refusal {
                ending = policy_ending(why);
            }
            if let (TurnEnding::Failed(error), Some((status, Some(wait)))) =
                (&mut ending, state.refusal)
            {
                if error.status == Some(status) {
                    error.retry_after_secs = Some(wait);
                }
            }
            if let (TurnEnding::Failed(error), Some(unreached)) =
                (&mut ending, state.unreached.take())
            {
                use crate::claude_code::gateway::{Unreached, UPSTREAM_UNREACHABLE};
                if error.status == Some(502)
                    && error.provider_code
                        == cortexkit_role_llm_runner::errors::provider_codes::PROVIDER_ERROR
                {
                    match unreached {
                        Unreached::NoConnection => {
                            error.provider_detail_code = Some(UPSTREAM_UNREACHABLE.into());
                        }
                        // The 502 was the gateway's own, so the run's error has no status.
                        Unreached::Fault(fault) => {
                            *error = fault.run_error(std::mem::take(&mut error.message)).into();
                        }
                    }
                }
            }
            if let (TurnEnding::Failed(error), Some(lost)) = (&mut ending, state.lost_login.take())
            {
                // The gateway's own refusal: the run's error has no status of a provider.
                if error.status == Some(400) {
                    *error = lost.run_error().into();
                }
            }
            if let (TurnEnding::Failed(error), Some(message)) = (&mut ending, state.too_long.take())
            {
                if error.status == Some(400)
                    && error.provider_code
                        == cortexkit_role_llm_runner::errors::provider_codes::CONTEXT_OVERFLOW
                {
                    error.message = message;
                }
            }
            if let (TurnEnding::Failed(error), Some(media)) =
                (&mut ending, state.media_refusal.take())
            {
                if error.status == Some(media.status) {
                    media.classify(error);
                }
            }
            state.refusal = None;
            state.provider_400.clear();
            state.interrupt_requested = false;
            state.turns += 1;
            let turn = state.turns;
            state.last_end = Some(TurnEnd {
                turn,
                at: Instant::now(),
                completed: matches!(ending, TurnEnding::Completed),
                interrupted: matches!(ending, TurnEnding::Interrupted),
                exited: false,
            });
            // Every prompt the turn took (folded in as a steer or not) ended with it.
            for prompt in state.prompts.values_mut() {
                if prompt.progress != Progress::Queued && prompt.ending.is_none() {
                    prompt.end(turn, ending.clone());
                }
            }
            if matches!(ending, TurnEnding::Interrupted) {
                state.release_untaken_steers(generation);
            }
            state.busy = false;
            state.opening.clear();
            state.settle_until = Some(Instant::now() + SETTLE);
        }
        Event::Prompt { uuid, progress } => {
            if progress == Progress::Started {
                state.took_in(uuid.clone());
            }
            if let Some(prompt) = state.prompts.get_mut(&uuid) {
                // Progress only moves forward; a late `started` never undoes an end.
                if !matches!(prompt.progress, Progress::Completed | Progress::Cancelled) {
                    prompt.progress = progress;
                }
            }
        }
        Event::Message | Event::Other => {}
    }
}
