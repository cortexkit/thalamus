//! Plan tool calls a host handed to the module to run, kept until the session's stored
//! history shows what became of them.
//!
//! Choosing how a queued send goes out needs to know whether a tool result is about to
//! reach the model for the first time (llm-runner `delivery_order`: a list naming
//! `tool_result` first rides that result rather than going out another way). The stored
//! history says so once the reply that asked for the result is stored. But some hosts
//! store a reply only when its step has finished, tool calls included: OpenCode 2 keeps a
//! call and its result in the same reply, so while a call runs the runner holds no row
//! showing it. Every plan tool call of such a host runs in this module (`head_tools`), so
//! the module itself knows a call is out. This is where it keeps that.
//!
//! A call stays here from when it is handed to its tool until the session stores its
//! next finished reply, not just until its result comes back. The result travels back
//! to the host first, and the host stores the reply holding it only when its step ends;
//! in between, a queued send is judged again on every pass, and only this record says a
//! tool result is still to be sent.
//!
//! Kept in memory, not in the store: a call runs in this process, and the host's process
//! (OpenCode 2's server, Pi's) stops with the module, so after a restart no call is out
//! and an empty record is the truth.
use super::Runner;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

/// The most calls one session keeps. A step hands out a few calls at a time, and each
/// finished reply, the host going idle or the session ending clears the session's calls,
/// so this bound is never met in practice. At the bound a further call is not kept: the
/// session already counts as having calls out, which is all the record is read for.
const MAX_PER_SESSION: usize = 256;

/// Per session reference, the keys of the plan tool calls handed out since the
/// session's newest stored reply. A session with none has no entry.
#[derive(Default)]
pub(crate) struct DispatchedCalls {
    sessions: Mutex<BTreeMap<String, BTreeSet<String>>>,
}

impl DispatchedCalls {
    fn sessions(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, BTreeSet<String>>> {
        self.sessions.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// A call was handed to its tool.
    pub(crate) fn dispatched(&self, session_ref: &str, call_key: &str) {
        let mut sessions = self.sessions();
        let calls = sessions.entry(session_ref.to_owned()).or_default();
        if calls.len() < MAX_PER_SESSION {
            calls.insert(call_key.to_owned());
        }
    }

    /// A call was cancelled: no result of it follows.
    pub(crate) fn cancelled(&self, session_ref: &str, call_key: &str) {
        let mut sessions = self.sessions();
        if let Some(calls) = sessions.get_mut(session_ref) {
            calls.remove(call_key);
            if calls.is_empty() {
                sessions.remove(session_ref);
            }
        }
    }

    /// The session stored a finished reply, which now says whether its step asked for
    /// tool results; or the session has no step running any more (its host is idle, or
    /// the session ended, expired or was parked).
    pub(crate) fn forget(&self, session_ref: &str) {
        self.sessions().remove(session_ref);
    }

    /// Whether a call of the session is out.
    pub(crate) fn any(&self, session_ref: &str) -> bool {
        self.sessions().contains_key(session_ref)
    }

    /// How many calls of the session are kept, for tests.
    #[cfg(test)]
    pub(crate) fn count(&self, session_ref: &str) -> usize {
        self.sessions().get(session_ref).map_or(0, BTreeSet::len)
    }
}

impl Runner {
    /// A plan tool call of the session was handed to its tool ([`DispatchedCalls`]).
    pub(crate) fn plan_call_dispatched(&self, session_ref: &str, call_key: &str) {
        self.dispatched_calls.dispatched(session_ref, call_key);
    }

    /// A plan tool call of the session was cancelled ([`DispatchedCalls`]).
    pub(crate) fn plan_call_cancelled(&self, session_ref: &str, call_key: &str) {
        self.dispatched_calls.cancelled(session_ref, call_key);
    }

    /// How many plan tool calls of the session are kept as out, for tests.
    #[cfg(test)]
    pub(crate) fn plan_calls_out(&self, session_ref: &str) -> usize {
        self.dispatched_calls.count(session_ref)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A call is kept from dispatch until cancelled or forgotten, a session with none
    /// leaves no entry behind, and one session's calls never touch another's.
    #[test]
    fn calls_are_kept_until_cancelled_or_forgotten() {
        let calls = DispatchedCalls::default();
        calls.dispatched("s1", "m1/c1");
        calls.dispatched("s1", "m1/c2");
        calls.dispatched("s2", "m9/c1");
        assert!(calls.any("s1"));
        calls.cancelled("s1", "m1/c1");
        assert_eq!(calls.count("s1"), 1);
        calls.cancelled("s1", "m1/c2");
        assert!(!calls.any("s1"));
        assert!(
            calls.sessions().get("s1").is_none(),
            "an empty session stays"
        );
        assert!(calls.any("s2"));
        calls.forget("s2");
        assert!(!calls.any("s2"));
        calls.cancelled("s3", "unknown");
        assert!(calls.sessions().is_empty());
    }

    /// A session keeps at most [`MAX_PER_SESSION`] calls, and still reads as having
    /// calls out past the bound.
    #[test]
    fn a_session_keeps_a_bounded_number_of_calls() {
        let calls = DispatchedCalls::default();
        for n in 0..MAX_PER_SESSION + 10 {
            calls.dispatched("s", &format!("m/c{n}"));
        }
        assert_eq!(calls.count("s"), MAX_PER_SESSION);
        assert!(calls.any("s"));
    }
}
