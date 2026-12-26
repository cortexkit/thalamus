//! A question for the account of a step of the conversation itself, while the module knows no
//! run for it. The host asks between two moments that the module writes down: a prompt it has
//! just taken, two prompts it took together, a turn it is about to start again. Such a step is
//! told to ask again, like one that routing doesn't answer. Left to the host's own choice, it
//! would go out on an account that nobody chose for it, past any spending limit.

use super::{Relay, Selection, SELECTION_RETRY_FIRST_MS};
use crate::runner::spend_check::Stop;

/// For how long a step is told to ask again. After that, no run is coming: it has ended.
const RUN_COMES_WITHIN_MS: u64 = 60_000;

impl Relay {
    pub(crate) fn asked_without_run(&self, session: &str, now: u64) -> Selection {
        let mut asked = self.runless.lock().unwrap_or_else(|p| p.into_inner());
        let since = *asked.entry(session.to_owned()).or_insert(now);
        if now.saturating_sub(since) < RUN_COMES_WITHIN_MS {
            return Selection::unanswered(SELECTION_RETRY_FIRST_MS, None);
        }
        asked.remove(session);
        crate::runner::routing::stopped(Stop::RunEnded)
    }

    /// The module knows the session's run.
    pub(crate) fn run_known(&self, session: &str) {
        let mut asked = self.runless.lock().unwrap_or_else(|p| p.into_inner());
        asked.remove(session);
    }
}
