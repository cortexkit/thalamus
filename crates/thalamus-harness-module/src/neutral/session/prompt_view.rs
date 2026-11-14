//! Which applied view each of a session's latest model requests was rendered with, so a
//! prompt-size reading can name it (`Conditions.last_prompt_view`).
//!
//! A notice or ride tells the provider the prompt size of the newest reply
//! (`last_prompt_tokens`). A reply can land after the provider has applied a newer view
//! than the one its request was rendered with: the request was already in flight. A
//! provider that took that reading as current would build another view for nothing and
//! make the next request rewrite the prompt cache a second time. So the reading names the
//! view its request was rendered with.
//!
//! Every model request of a compacting session is rendered from the runner's step answer.
//! Each step answer records the view version it rendered with, and the ordinal of the
//! newest stored message when it answered. The request's reply is stored after that
//! message, so the step that produced a reply is the latest one recorded whose ordinal is
//! below the reply's. The records live in memory only: after a restart, or once a reply's
//! step has rolled out of the list, a reading names no view rather than a guessed one.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

/// How many of a session's latest step answers are kept. A reading is reported by the
/// notice or ride that follows its reply, which comes long before this many more
/// requests are rendered.
pub const KEPT: usize = 8;

/// One step answer: the request it rendered and where the transcript stood.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RenderedStep {
    /// The ordinal of the newest stored message when the step answered, 0 for an empty
    /// transcript. The reply to its request is stored after it.
    pub after: u64,
    /// The version of the applied view the request was rendered with, 0 for none.
    pub view: u64,
}

/// The latest step answers of each session, newest last.
#[derive(Default)]
pub struct RenderedSteps(Mutex<HashMap<String, VecDeque<RenderedStep>>>);

impl RenderedSteps {
    /// A step of `session_ref` answered with the newest stored message at ordinal
    /// `after`, rendering under the applied view `view` (`None` when none was applied).
    /// A step answered again with nothing new stored replaces the one before it: only
    /// the later answer's request goes out, as when a run's first request is planned
    /// again because a pending plan change replaced its system text and tools.
    pub fn record(&self, session_ref: &str, after: u64, view: Option<u64>) {
        let step = RenderedStep {
            after,
            view: view.unwrap_or(0),
        };
        let mut sessions = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let steps = sessions.entry(session_ref.to_owned()).or_default();
        if steps.back().is_some_and(|last| last.after == after) {
            steps.pop_back();
        }
        steps.push_back(step);
        while steps.len() > KEPT {
            steps.pop_front();
        }
    }

    /// The step answers of `session_ref` recorded now, oldest first.
    pub fn of(&self, session_ref: &str) -> Recent {
        Recent(
            self.0
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(session_ref)
                .map(|steps| steps.iter().copied().collect())
                .unwrap_or_default(),
        )
    }

    /// Drop what is kept of `session_ref`, an erased session.
    pub fn forget(&self, session_ref: &str) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
    }
}

/// How many of a session's latest requests that went out without asking are kept. Only
/// the ones since the newest measured reply's kept request matter to a size reading.
pub const UNASKED_KEPT: usize = 32;

/// When each session's latest model requests that did not ask the module were rendered,
/// by the host's clock, oldest first. The host's plugin reports each after it has gone
/// out. Kept in memory only: a reading taken without them errs high
/// (`measured_anchor` in the session module).
#[derive(Default)]
pub struct UnaskedRequests(Mutex<HashMap<String, VecDeque<u64>>>);

impl UnaskedRequests {
    /// A request of `session_ref` rendered at `at_ms` went out without asking.
    pub fn record(&self, session_ref: &str, at_ms: u64) {
        let mut sessions = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let marks = sessions.entry(session_ref.to_owned()).or_default();
        if marks.back().is_some_and(|last| *last >= at_ms) {
            return;
        }
        marks.push_back(at_ms);
        while marks.len() > UNASKED_KEPT {
            marks.pop_front();
        }
    }

    /// The render times kept for `session_ref`, oldest first.
    pub fn of(&self, session_ref: &str) -> Vec<u64> {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .map(|marks| marks.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Drop what is kept of `session_ref`, an erased session.
    pub fn forget(&self, session_ref: &str) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
    }
}

/// A session's latest step answers, oldest first ([`RenderedSteps::of`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Recent(Vec<RenderedStep>);

impl Recent {
    /// The view version the request that produced the reply at `ordinal` was rendered
    /// with, 0 for none: that of the latest step answered while the newest stored
    /// message was below the reply. `None` when no such step is recorded.
    pub fn view_of(&self, ordinal: u64) -> Option<u64> {
        self.0
            .iter()
            .rev()
            .find(|step| step.after < ordinal)
            .map(|step| step.view)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A reply is attributed to the step answered just before it was stored, whatever
    /// view later steps rendered with.
    #[test]
    fn a_reply_names_the_view_of_the_step_answered_before_it() {
        let steps = RenderedSteps::default();
        steps.record("s", 4, Some(5));
        steps.record("s", 5, Some(6));
        let recent = steps.of("s");
        assert_eq!(recent.view_of(5), Some(5));
        assert_eq!(recent.view_of(6), Some(6));
        assert_eq!(recent.view_of(4), None, "a reply older than every step");
        assert_eq!(steps.of("other").view_of(5), None);
    }

    /// A step rendered with no view applied is recorded as 0, not left out.
    #[test]
    fn a_step_without_a_view_names_none() {
        let steps = RenderedSteps::default();
        steps.record("s", 0, None);
        assert_eq!(steps.of("s").view_of(1), Some(0));
    }

    /// A step answered again with nothing new stored replaces the one before; only the
    /// latest steps are kept, and an erased session keeps none.
    #[test]
    fn steps_are_replaced_rolled_and_forgotten() {
        let steps = RenderedSteps::default();
        steps.record("s", 3, Some(1));
        steps.record("s", 3, Some(2));
        assert_eq!(steps.of("s").0.len(), 1);
        assert_eq!(steps.of("s").view_of(4), Some(2));
        for after in 4..4 + KEPT as u64 {
            steps.record("s", after, Some(after));
        }
        let recent = steps.of("s");
        assert_eq!(recent.0.len(), KEPT);
        assert_eq!(
            recent.view_of(4),
            None,
            "the step before ordinal 4 rolled out"
        );
        assert_eq!(recent.view_of(5), Some(4));
        steps.forget("s");
        assert_eq!(steps.of("s"), Recent::default());
    }
}
