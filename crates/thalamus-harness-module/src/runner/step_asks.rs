//! Whether a model request that follows a tool result has anything to ask the module for.
//!
//! A host's plugin asks the module before every model request, and most of those
//! questions change nothing: the plugin holds the request it sent last and only appends
//! to it. What a later request of the same run can still need from the module is small,
//! and the module knows each case no later than when it answers the tool call the
//! request follows:
//!
//! - a send waits for a model request that carries a tool result (`request_rides`);
//! - the session's compaction provider handed over a view that isn't applied yet;
//! - the session's prompt cache is proven expired, which is a cause to ask the provider
//!   for a view ([`Runner::cache_expired`]);
//! - the module started while the run was under way, so it has answered no step of the
//!   run yet (the host's endpoint knows this, and says `fresh`).
//!
//! So each settled tool call's answer says whether one of them holds
//! ([`Runner::step_asks`]), and each answered step says what the plugin can check alone
//! until the next one ([`Asks`]): whether every request of the run must ask, and how far
//! the request may grow before the module must look at its size again.
//!
//! Until the plugin acts on this, it still asks every time, says for each request
//! whether it would have asked, and what the answer held that it would have missed.
use super::*;
use serde::Serialize;

/// What a step's answer tells the plugin about the requests after it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Asks {
    /// Every request of this run asks: the run has a step limit or an output limit,
    /// which are counted and enforced where a step is answered.
    pub every_step: bool,
    /// How many bytes the request's messages may still grow before a request must ask
    /// again, for a session whose requests are sized against its model's window. A
    /// token is at least one byte, so a request that grew by fewer bytes than the
    /// tokens left under the usable window is still under it. Left out for a session
    /// with no such check.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub room_bytes: Option<u64>,
    /// Why this step asked the session's compaction provider for a view, when it did.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub rode: Vec<String>,
}

impl Asks {
    /// From a step's size check: the request's size and the usable window it was held
    /// against, both in tokens (`None` for a session with no compaction provider), and
    /// whether the run has a limit.
    pub(crate) fn of(sized: Option<(u64, u64)>, rode: Vec<String>, every_step: bool) -> Self {
        Self {
            every_step,
            room_bytes: sized.map(|(request, usable)| usable.saturating_sub(request)),
            rode,
        }
    }
}

impl Runner {
    /// Why the session's next model request must ask the module before it goes out, when
    /// something waits that only a step's answer delivers: `send`, `view` or `cache`.
    /// `unknown` when it couldn't be read, which asks as well.
    pub(crate) fn step_asks(&self, session_ref: &str) -> Option<&'static str> {
        match self.send_waits_for_a_result(session_ref) {
            Ok(true) => return Some("send"),
            Ok(false) => {}
            Err(_) => return Some("unknown"),
        }
        if let Some(compaction) = self.compaction() {
            match compaction.sessions.view_waits(session_ref) {
                Ok(true) => return Some("view"),
                Ok(false) => {}
                Err(_) => return Some("unknown"),
            }
        }
        self.cache_expired(session_ref, self.now())
            .then_some("cache")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The room is what is left under the usable window, counted one byte per token, and
    /// none once the request is at or over it.
    #[test]
    fn the_room_is_the_tokens_left_under_the_usable_window() {
        assert_eq!(
            Asks::of(Some((600_000, 900_000)), Vec::new(), false).room_bytes,
            Some(300_000)
        );
        assert_eq!(
            Asks::of(Some((900_001, 900_000)), vec!["OverLimit".into()], false).room_bytes,
            Some(0)
        );
        assert_eq!(Asks::of(None, Vec::new(), true).room_bytes, None);
        assert_eq!(
            serde_json::to_value(Asks::of(None, Vec::new(), true)).unwrap(),
            serde_json::json!({"every_step": true})
        );
    }
}
