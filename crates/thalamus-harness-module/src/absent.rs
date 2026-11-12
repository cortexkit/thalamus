//! What to make of a module that didn't take a call.
//!
//! A turn can outlive a restart of this module, and the daemon can restart every module
//! at once. For some seconds the modules this one calls (a tool provider, the compaction
//! provider) are then not serving yet. Failing the turn's request for that would cut a
//! turn the restart itself did not cut, so a request that needs a module which is only
//! away is asked again by its host, inside a bound, and fails as it always did when the
//! module is gone or the bound has passed.
//!
//! This is about calls the other module never saw: the daemon refused to open the route.
//! A call that reached a module and then got no answer in time is a timeout, as before,
//! because the module may have acted on it.

use serde_json::Value;
use std::{collections::HashMap, sync::Mutex, time::Duration};

/// Whether a module the daemon wouldn't open a route to is expected back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Absence {
    /// Starting, restarting, reloading or briefly unreachable: ask again.
    Away,
    /// Not installed, removed, disabled, failed for good, or refused for what the call
    /// is: asking again changes nothing.
    Gone,
}

/// Classifies the daemon's refusal of a route open, from its `code` and `detail`.
///
/// The codes that mean "ask again" are the daemon protocol's own list
/// ([`subc_protocol::error_codes::is_retryable_route_open`]): a module that is starting,
/// reloading, not connected right now or slow to take the route, and a scope the daemon
/// hasn't caught up with. Every other code is gone, a code that list doesn't know
/// included: the request then fails as it did before this rule existed, where waiting on
/// a refusal that never changes would hold every turn for the whole budget.
///
/// One refinement: `target_unavailable` alone covers both a module that is coming back
/// (stopped with a respawn pending, unresponsive, a connection that just dropped) and one
/// that is not (failed, disabled). A daemon that knows says so in `detail.expected_back`,
/// and `false` there is gone. An older daemon leaves the member out, and then the module
/// is taken to be coming back: a module that is down for good costs one wait of the
/// budget, which is better than cutting the turns of one that was only restarting.
pub(crate) fn absence(code: &str, detail: &Value) -> Absence {
    if code == subc_protocol::error_codes::TARGET_UNAVAILABLE
        && detail["expected_back"] == Value::Bool(false)
    {
        return Absence::Gone;
    }
    if subc_protocol::error_codes::is_retryable_route_open(code) {
        Absence::Away
    } else {
        Absence::Gone
    }
}

/// How long one session's requests wait on one module that stays away, counted from the
/// first away answer in an unbroken run of them. It is shorter than the five minutes a
/// host's plugin waits out an outage of this module, so the request ends here, with the
/// error that names what was missing, before the plugin gives up with its own.
pub(crate) const AWAY_BUDGET: Duration = Duration::from_secs(240);

/// Since when each session has been waiting on each module that is away.
#[derive(Default)]
pub(crate) struct AwayClock {
    since: Mutex<HashMap<(String, String), tokio::time::Instant>>,
}

impl AwayClock {
    /// `module` was away for `session` just now. Whether the session may still wait on
    /// it: true until [`AWAY_BUDGET`] has passed since the first such answer that no
    /// [`Self::answered`] followed.
    pub(crate) fn waits(&self, session: &str, module: &str) -> bool {
        let now = tokio::time::Instant::now();
        let mut since = self.since.lock().unwrap_or_else(|p| p.into_inner());
        let first = *since
            .entry((session.to_owned(), module.to_owned()))
            .or_insert(now);
        now.duration_since(first) < AWAY_BUDGET
    }

    /// `module` answered `session` (with anything at all): a later absence starts a new
    /// wait.
    pub(crate) fn answered(&self, session: &str, module: &str) {
        self.since
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&(session.to_owned(), module.to_owned()));
    }

    /// Time left before the next away answer must become the caller's usual failure.
    pub(crate) fn remaining(&self, session: &str, module: &str) -> Duration {
        self.since
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&(session.to_owned(), module.to_owned()))
            .map(|first| AWAY_BUDGET.saturating_sub(first.elapsed()))
            .unwrap_or(AWAY_BUDGET)
    }

    /// Forget `session`, which ended.
    pub(crate) fn forget(&self, session: &str) {
        self.since
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|(waiting, _), _| waiting != session);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_module_that_is_starting_or_reloading_is_away() {
        for code in ["module_warming", "module_reloading", "module_timeout"] {
            assert_eq!(absence(code, &Value::Null), Absence::Away, "{code}");
        }
    }

    #[test]
    fn target_unavailable_follows_what_the_daemon_says_and_is_away_when_it_says_nothing() {
        assert_eq!(
            absence("target_unavailable", &json!({"expected_back": true})),
            Absence::Away
        );
        assert_eq!(
            absence("target_unavailable", &json!({"expected_back": false})),
            Absence::Gone
        );
        assert_eq!(absence("target_unavailable", &Value::Null), Absence::Away);
        assert_eq!(
            absence("target_unavailable", &json!({"state": "stopped"})),
            Absence::Away
        );
        // Only a boolean false gives up.
        assert_eq!(
            absence("target_unavailable", &json!({"expected_back": "false"})),
            Absence::Away
        );
    }

    #[test]
    fn a_module_that_is_not_there_or_may_not_be_called_is_gone() {
        for code in [
            "unknown_module",
            "module_removed",
            "module_no_protocol",
            "capability_forbidden",
            "op_not_allowed",
            "scope_not_carrier",
            "scope_bind_proof_required",
            "invalid_request",
        ] {
            assert_eq!(absence(code, &Value::Null), Absence::Gone, "{code}");
        }
        // A code that says the module is gone is not softened by a detail.
        assert_eq!(
            absence("unknown_module", &json!({"expected_back": true})),
            Absence::Gone
        );
    }

    #[test]
    fn a_scope_the_daemon_has_not_caught_up_with_is_away() {
        for code in ["scope_not_synced", "scope_changed"] {
            assert_eq!(absence(code, &Value::Null), Absence::Away, "{code}");
        }
    }

    #[test]
    fn a_code_the_protocol_does_not_list_is_gone() {
        assert_eq!(absence("some_new_code", &Value::Null), Absence::Gone);
        assert_eq!(absence("", &Value::Null), Absence::Gone);
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_waits_on_an_away_module_until_the_budget_and_again_after_an_answer() {
        let clock = AwayClock::default();
        assert!(clock.waits("s", "m"));
        tokio::time::advance(AWAY_BUDGET - Duration::from_secs(1)).await;
        assert!(clock.waits("s", "m"));
        // Another session, and another module of the same session, have clocks of their own.
        assert!(clock.waits("other", "m"));
        assert!(clock.waits("s", "n"));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(!clock.waits("s", "m"));
        assert!(
            !clock.waits("s", "m"),
            "the wait doesn't start again by asking"
        );
        assert!(clock.waits("other", "m"));
        clock.answered("s", "m");
        assert!(clock.waits("s", "m"));
        clock.forget("other");
        tokio::time::advance(AWAY_BUDGET).await;
        assert!(
            clock.waits("other", "m"),
            "a forgotten session starts afresh"
        );
    }
}
