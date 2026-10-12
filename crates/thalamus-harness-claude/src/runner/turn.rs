use std::collections::HashMap;

use uuid::Uuid;

use super::protocol_shim::{LifecycleState, ResultMsg};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Completed,
    Interrupted,
    Failed(Failure),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Failure {
    Provider { status: Option<u16> },
    Context,
    Execution,
    HostExited,
}

pub(super) struct Prompt {
    pub state: LifecycleState,
    pub seen_lifecycle: bool,
    pub delivery_id: Option<String>,
    pub text: String,
}

#[derive(Default)]
pub(super) struct Turns {
    pub prompts: HashMap<Uuid, Prompt>,
    pub open: bool,
    pub interrupted: bool,
    pub candidate: Option<ResultMsg>,
    pub epoch: u64,
}

impl Turns {
    pub fn wrote(&mut self, uuid: Uuid, delivery_id: Option<String>, text: String) {
        // A write after a result must wait for its own result, not inherit the old outcome.
        self.candidate = None;
        self.prompts.insert(
            uuid,
            Prompt {
                state: LifecycleState::Queued,
                seen_lifecycle: false,
                delivery_id,
                text,
            },
        );
    }

    pub fn lifecycle(&mut self, uuid: Uuid, state: LifecycleState) -> bool {
        let started = state == LifecycleState::Started;
        let p = self.prompts.entry(uuid).or_insert_with(|| Prompt {
            state: LifecycleState::Queued,
            seen_lifecycle: false,
            delivery_id: None,
            text: String::new(),
        });
        // Replayed terminal frames must not resurrect a completed command.
        if matches!(
            p.state,
            LifecycleState::Completed | LifecycleState::Cancelled
        ) {
            return false;
        }
        p.state = state;
        p.seen_lifecycle = true;
        if started {
            self.candidate = None;
        }
        if started && !self.open {
            self.open = true;
            self.epoch += 1;
            return true;
        }
        false
    }

    pub fn result(&mut self, result: ResultMsg) {
        let abort = matches!(
            result.terminal_reason.as_deref(),
            Some("aborted_tools" | "aborted_streaming")
        );
        // An unsolicited aborted result describes a cancelled intermediate step, not the
        // final answer. An abort caused by our own interrupt is a valid terminal candidate.
        if abort && !self.interrupted {
            return;
        }
        self.candidate = Some(result);
    }

    pub fn outstanding(&self) -> bool {
        self.prompts.values().any(|p| {
            !matches!(
                p.state,
                LifecycleState::Completed | LifecycleState::Cancelled
            )
        })
    }

    pub fn finish(&mut self) -> Option<(Outcome, ResultMsg)> {
        if !self.open || self.outstanding() {
            return None;
        }
        let result = self.candidate.take()?;
        let outcome = outcome(&result, self.interrupted);
        self.open = false;
        self.interrupted = false;
        Some((outcome, result))
    }
}

fn outcome(result: &ResultMsg, interrupted: bool) -> Outcome {
    if interrupted && result.subtype == "error_during_execution" {
        Outcome::Interrupted
    } else if matches!(
        result.terminal_reason.as_deref(),
        Some("prompt_too_long" | "blocking_limit")
    ) {
        Outcome::Failed(Failure::Context)
    } else if result.is_error && result.terminal_reason.as_deref() == Some("api_error") {
        Outcome::Failed(Failure::Provider {
            status: result.api_error_status,
        })
    } else if !result.is_error
        && result.terminal_reason.as_deref() == Some("completed")
        && !result.subtype.starts_with("error_")
    {
        Outcome::Completed
    } else {
        Outcome::Failed(Failure::Execution)
    }
}
