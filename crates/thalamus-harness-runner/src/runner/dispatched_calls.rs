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
//! This map tracks dispatches in the current module instance. A held host can outlive a
//! module restart, even though the map starts empty. Durable call records and the host's
//! own history are separate sources of evidence during recovery.
//!
//! A session's calls are dropped on what the runner reads of its host: the host is idle,
//! or a finished reply is stored. The runner makes those reads with the session's lock
//! released, and acts on them only once it has the lock back. Meanwhile a turn may have
//! started and handed out a call, which the read knew nothing of. So such a read notes
//! where the hand-outs stand before it begins ([`DispatchedCalls::mark`]), and drops only
//! the calls handed out before that ([`DispatchedCalls::forget_before`]).
use super::Runner;
use std::collections::BTreeMap;
use std::sync::Mutex;

/// The most calls one session keeps. A step hands out a few calls at a time, and each
/// finished reply, the host going idle or the session ending clears the session's calls,
/// so this bound is never met in practice. At the bound a further call is not kept: the
/// session already counts as having calls out, which is all the record is read for.
const MAX_PER_SESSION: usize = 256;

/// Where the hand-outs stood at one moment: every call handed out before it is ordered
/// below it, every call handed out after it at or above it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DispatchMark(u64);

/// Per session reference, the plan tool calls handed out since the session's newest
/// stored reply, each with its place in the order calls are handed out. A session with
/// none has no entry.
#[derive(Default)]
pub(crate) struct DispatchedCalls {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// The place the next call handed out takes. One count for every session, so it
    /// never starts again when a session's entry is removed.
    next: u64,
    sessions: BTreeMap<String, BTreeMap<String, u64>>,
}

impl DispatchedCalls {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// A call was handed to its tool.
    pub(crate) fn dispatched(&self, session_ref: &str, call_key: &str) {
        let mut state = self.state();
        let at = state.next;
        state.next += 1;
        let calls = state.sessions.entry(session_ref.to_owned()).or_default();
        if calls.len() < MAX_PER_SESSION || calls.contains_key(call_key) {
            calls.insert(call_key.to_owned(), at);
        }
    }

    /// A call was cancelled: no result of it follows.
    pub(crate) fn cancelled(&self, session_ref: &str, call_key: &str) {
        let mut state = self.state();
        if let Some(calls) = state.sessions.get_mut(session_ref) {
            calls.remove(call_key);
            if calls.is_empty() {
                state.sessions.remove(session_ref);
            }
        }
    }

    /// Where the hand-outs stand now. A read of the host made with the session's lock
    /// released notes this before it begins, and passes it to [`Self::forget_before`].
    pub(crate) fn mark(&self) -> DispatchMark {
        DispatchMark(self.state().next)
    }

    /// The session has no step running any more: it ended, expired or was parked. Every
    /// call of it is dropped.
    pub(crate) fn forget(&self, session_ref: &str) {
        self.state().sessions.remove(session_ref);
    }

    /// A read that began at `mark` found the session's step over: its host was idle, or
    /// it had stored a finished reply, which now says whether its step asked for tool
    /// results. The calls handed out before `mark` are dropped. A call handed out since
    /// belongs to a turn the read knew nothing of, and stays.
    pub(crate) fn forget_before(&self, session_ref: &str, mark: DispatchMark) {
        let mut state = self.state();
        if let Some(calls) = state.sessions.get_mut(session_ref) {
            calls.retain(|_, at| *at >= mark.0);
            if calls.is_empty() {
                state.sessions.remove(session_ref);
            }
        }
    }

    /// Whether a call of the session is out.
    pub(crate) fn any(&self, session_ref: &str) -> bool {
        self.state().sessions.contains_key(session_ref)
    }

    /// How many calls of the session are kept, for tests.
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn count(&self, session_ref: &str) -> usize {
        self.state()
            .sessions
            .get(session_ref)
            .map_or(0, BTreeMap::len)
    }
}

impl Runner {
    /// Where the hand-outs of plan tool calls stand now ([`DispatchedCalls::mark`]). A
    /// host notes it before it reads rows it hands over with
    /// [`Runner::batch_read_at`].
    pub fn dispatch_mark(&self) -> DispatchMark {
        self.dispatched_calls.mark()
    }

    /// A plan tool call of the session was handed to its tool ([`DispatchedCalls`]).
    pub fn plan_call_dispatched(&self, session_ref: &str, call_key: &str) {
        self.dispatched_calls.dispatched(session_ref, call_key);
    }

    /// A plan tool call of the session was cancelled ([`DispatchedCalls`]).
    pub(crate) fn plan_call_cancelled(&self, session_ref: &str, call_key: &str) {
        self.dispatched_calls.cancelled(session_ref, call_key);
    }

    /// How many plan tool calls of the session are kept as out, for tests.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn plan_calls_out(&self, session_ref: &str) -> usize {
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
            !calls.state().sessions.contains_key("s1"),
            "an empty session stays"
        );
        assert!(calls.any("s2"));
        calls.forget("s2");
        assert!(!calls.any("s2"));
        calls.cancelled("s3", "unknown");
        assert!(calls.state().sessions.is_empty());
    }

    /// A forget at a mark drops only the session's calls handed out before the mark,
    /// whichever session handed out the calls between, and leaves no empty entry; a
    /// whole forget drops the rest.
    #[test]
    fn a_forget_at_a_mark_keeps_the_calls_handed_out_since() {
        let calls = DispatchedCalls::default();
        calls.dispatched("s1", "m1/c1");
        calls.dispatched("s2", "m9/c1");
        let mark = calls.mark();
        calls.dispatched("s2", "m9/c2");
        calls.dispatched("s1", "m2/c1");
        calls.forget_before("s1", mark);
        assert_eq!(calls.count("s1"), 1);
        assert!(calls.state().sessions["s1"].contains_key("m2/c1"));
        assert_eq!(calls.count("s2"), 2, "another session's calls stay");
        calls.forget_before("s1", calls.mark());
        assert!(
            !calls.state().sessions.contains_key("s1"),
            "an empty session stays"
        );
        // A call handed out again after the mark is kept under its new place.
        calls.dispatched("s3", "m3/c1");
        let mark = calls.mark();
        calls.dispatched("s3", "m3/c1");
        calls.forget_before("s3", mark);
        assert_eq!(calls.count("s3"), 1);
        calls.forget("s3");
        assert!(!calls.any("s3"));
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
