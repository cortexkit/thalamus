//! What the gateway remembers between a summary request and the turn after it.
//!
//! When the harness compacts a conversation, it asks for a summary and then rebuilds
//! its history around the reply. The rebuilt array is a wholesale replacement, which
//! the lineage machinery detects on the FOLLOWING request as a fork. Both halves are
//! visible to the gateway, but they arrive as separate requests, and by the time the
//! fork is detected the summary request is long finished.
//!
//! A fork on its own does not say a compaction caused it: rewinds, history edits and
//! resumed sessions all rebuild the array the same way. Telling them apart matters
//! because a consumer that inherits a conversation's history across a fork would, on a
//! rewind, restore content the person had deliberately removed. So the fork carries
//! the answer to "did we see the harness ask for a summary just before this", and this
//! map is where that answer waits in between.
//!
//! DELIBERATELY IN MEMORY. The summary request bypasses the transform and writes
//! nothing durable; that effect-freedom is asserted on directly, and a restart between
//! the two requests loses the observation. Losing it is safe in the direction that
//! matters (the consumer declines to inherit, and the conversation starts fresh rather
//! than wrongly inheriting), and a durable write here would trade a rare, bounded,
//! self-announcing cost for a permanent hole in the property the bypass rests on.
//!
//! SCOPED PER AGENT, NOT PER SESSION. Subagents share the parent's wire session id and
//! run at the same time as it, so a subagent's turn can land between a parent's summary
//! request and the parent's next one. Keyed on the session alone, that turn would
//! consume or invalidate an observation belonging to a different conversation.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

/// Maximum observations retained. Each entry is small and lives only from one request
/// to the next, so this is a guard against a pathological caller rather than a working
/// limit; ordinary use holds one entry per active conversation.
pub const OBSERVATION_CAP: usize = 10_000;

/// A summary request the gateway recognised, waiting for the turn that follows it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Observation {
    /// Ingress sequence of the summary request. The following turn compares against
    /// this to establish that nothing came between them.
    seq: u64,
    /// When it was seen, used only to evict entries whose conversation went away.
    seen_at_ms: i64,
}

/// A cloneable handle to the map of recognised summary requests.
///
/// Empty by default, and a gateway with no compaction handling configured simply never
/// records into it.
#[derive(Debug, Clone, Default)]
pub struct CompactionObservations {
    inner: Arc<Mutex<HashMap<String, Observation>>>,
}

impl CompactionObservations {
    pub fn new() -> Self {
        Self::default()
    }

    /// Note that a summary request was recognised for this conversation.
    ///
    /// The key is the session and agent, which is everything available at recognition
    /// time: the summary request bypasses the transform, so no lineage has been
    /// resolved and no epoch exists yet for the conversation it belongs to.
    ///
    /// A second summary request before the first is claimed replaces it. The harness
    /// only rebuilds around the most recent reply, so the newer one is the one whose
    /// fork is coming.
    pub fn record(&self, session_id: &str, agent_id: Option<&str>, seq: u64, now_ms: i64) {
        let Ok(mut map) = self.inner.lock() else {
            // A poisoned lock means a previous holder panicked mid-update. Clearing and
            // continuing costs at most a declined inheritance on conversations that were
            // mid-compaction, which is the same safe direction as a restart.
            self.reset_poisoned();
            return;
        };
        if map.len() >= OBSERVATION_CAP && !map.contains_key(&key(session_id, agent_id)) {
            evict_oldest(&mut map);
        }
        map.insert(
            key(session_id, agent_id),
            Observation {
                seq,
                seen_at_ms: now_ms,
            },
        );
    }

    /// Whether the observation for this conversation would be claimed by a request at
    /// `seq`, without consuming it.
    ///
    /// Separate from claiming because the answer is needed while deciding what to write
    /// durably, and the observation must not be spent until that write commits. A
    /// consumed observation with a rolled-back write would leave the replacement
    /// recorded as unexplained, which is the one direction that silently loses history.
    pub fn would_claim(&self, session_id: &str, agent_id: Option<&str>, seq: u64) -> bool {
        let Ok(map) = self.inner.lock() else {
            self.reset_poisoned();
            return false;
        };
        map.get(&key(session_id, agent_id))
            .is_some_and(|observed| seq > observed.seq)
    }

    /// Claim the observation for a conversation whose history was just replaced.
    ///
    /// Answers true only if a summary request was seen for this exact conversation and
    /// nothing has been through the transform for it since. Claiming removes the
    /// observation, so a later replacement in the same conversation is judged on its
    /// own evidence rather than inheriting this one's.
    ///
    /// `seq` is the ingress sequence of the request that carried the replacement.
    /// Requests that never reach the transform, such as token counts and liveness
    /// probes, cannot separate the two halves because they never call this.
    pub fn claim(&self, session_id: &str, agent_id: Option<&str>, seq: u64) -> bool {
        let Ok(mut map) = self.inner.lock() else {
            self.reset_poisoned();
            return false;
        };
        let key = key(session_id, agent_id);
        let Some(observed) = map.get(&key) else {
            return false;
        };
        // A request that began BEFORE the summary request cannot be the turn that
        // followed it; it was already in flight and its array predates the rebuild.
        let adjacent = seq > observed.seq;
        map.remove(&key);
        adjacent
    }

    /// Drop the observation for a conversation that went through the transform without
    /// replacing its history.
    ///
    /// This is what makes the observation mean "immediately preceding" rather than
    /// "at some point earlier": an ordinary turn between the summary request and a
    /// later replacement breaks the adjacency, and the replacement is then judged as
    /// though no summary had been seen.
    pub fn clear(&self, session_id: &str, agent_id: Option<&str>) {
        let Ok(mut map) = self.inner.lock() else {
            self.reset_poisoned();
            return;
        };
        map.remove(&key(session_id, agent_id));
    }

    /// Remove observations older than `max_age_ms`.
    ///
    /// An observation is normally claimed or cleared by the next turn, so anything that
    /// survives belongs to a conversation that ended mid-compaction and will never
    /// return.
    pub fn sweep(&self, now_ms: i64, max_age_ms: i64) -> usize {
        let Ok(mut map) = self.inner.lock() else {
            self.reset_poisoned();
            return 0;
        };
        let before = map.len();
        map.retain(|_, observed| now_ms.saturating_sub(observed.seen_at_ms) < max_age_ms);
        before - map.len()
    }

    pub fn len(&self) -> usize {
        match self.inner.lock() {
            Ok(map) => map.len(),
            Err(_) => {
                self.reset_poisoned();
                0
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Recover from a poisoned lock by emptying the map.
    ///
    /// Reporting a map that still holds entries as empty would be worse than losing
    /// them: the entries drive a decision that fails safe when absent, so discarding
    /// them costs a declined inheritance, while reading a corrupt map could claim an
    /// adjacency that never happened.
    fn reset_poisoned(&self) {
        if let Err(poisoned) = self.inner.lock() {
            poisoned.into_inner().clear();
        }
    }
}

/// The map key: a conversation within a launch. A parent and each of its subagents get
/// their own, because they share a session id but are separate conversations.
fn key(session_id: &str, agent_id: Option<&str>) -> String {
    match agent_id {
        Some(agent) => format!("{session_id}\u{241f}{agent}"),
        None => session_id.to_string(),
    }
}

/// Evict the least recently seen entry to make room.
fn evict_oldest(map: &mut HashMap<String, Observation>) {
    if let Some(oldest) = map
        .iter()
        .min_by_key(|(_, observed)| observed.seen_at_ms)
        .map(|(key, _)| key.clone())
    {
        map.remove(&oldest);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_replacement_right_after_a_summary_request_claims_the_observation() {
        let seen = CompactionObservations::new();
        seen.record("s1", None, 10, 1_000);
        assert!(seen.claim("s1", None, 11));
    }

    /// Claiming consumes: a second replacement in the same conversation is judged on
    /// its own evidence, not on an observation already spent.
    #[test]
    fn an_observation_is_claimed_once() {
        let seen = CompactionObservations::new();
        seen.record("s1", None, 10, 1_000);
        assert!(seen.claim("s1", None, 11));
        assert!(
            !seen.claim("s1", None, 12),
            "the second replacement has no summary request of its own"
        );
    }

    /// The property the whole map exists to establish. An ordinary turn between the
    /// summary request and a replacement means the replacement was not caused by it.
    #[test]
    fn an_intervening_turn_breaks_the_adjacency() {
        let seen = CompactionObservations::new();
        seen.record("s1", None, 10, 1_000);
        seen.clear("s1", None);
        assert!(!seen.claim("s1", None, 12));
    }

    /// Subagents share the parent's session id and run concurrently, so a subagent turn
    /// landing between a parent's summary request and the parent's next turn must not
    /// consume the parent's observation.
    #[test]
    fn a_subagent_turn_cannot_consume_the_parents_observation() {
        let seen = CompactionObservations::new();
        seen.record("s1", None, 10, 1_000);

        seen.clear("s1", Some("agent-a"));
        assert!(
            !seen.claim("s1", Some("agent-a"), 11),
            "the subagent never had an observation of its own"
        );

        assert!(
            seen.claim("s1", None, 12),
            "the parent's observation survives a subagent's turn"
        );
    }

    /// A parent and a subagent compacting at the same time keep separate observations.
    #[test]
    fn parent_and_subagent_observations_are_independent() {
        let seen = CompactionObservations::new();
        seen.record("s1", None, 10, 1_000);
        seen.record("s1", Some("agent-a"), 11, 1_000);

        assert!(seen.claim("s1", Some("agent-a"), 12));
        assert!(
            seen.claim("s1", None, 13),
            "claiming the subagent's must not consume the parent's"
        );
    }

    /// A request already in flight when the summary request arrived carries an array
    /// that predates the rebuild, so it cannot be the turn that followed it.
    #[test]
    fn a_request_that_began_earlier_does_not_claim() {
        let seen = CompactionObservations::new();
        seen.record("s1", None, 10, 1_000);
        assert!(!seen.claim("s1", None, 9));
    }

    /// Without a summary request there is nothing to claim, which is what makes a
    /// rewind or a resumed session distinguishable from a compaction.
    #[test]
    fn a_replacement_with_no_summary_request_claims_nothing() {
        let seen = CompactionObservations::new();
        assert!(!seen.claim("s1", None, 5));
    }

    /// Asking does not spend. The durable write that acts on the answer has to be able
    /// to fail without having consumed the evidence that justified it.
    #[test]
    fn asking_whether_an_observation_would_be_claimed_does_not_consume_it() {
        let seen = CompactionObservations::new();
        seen.record("s1", None, 10, 1_000);

        assert!(seen.would_claim("s1", None, 11));
        assert!(
            seen.would_claim("s1", None, 11),
            "asking twice gives the same answer"
        );
        assert!(
            seen.claim("s1", None, 11),
            "and the observation is still there to claim"
        );
    }

    /// The two answers have to agree, or a decision made on one and committed on the
    /// other would record a replacement as unexplained when it was not.
    #[test]
    fn asking_and_claiming_agree() {
        let seen = CompactionObservations::new();
        seen.record("s1", None, 10, 1_000);

        assert!(
            !seen.would_claim("s1", None, 9),
            "too early to be the successor"
        );
        assert!(!seen.claim("s1", None, 9));

        assert!(!seen.would_claim("s2", None, 11), "no observation at all");
        assert!(!seen.claim("s2", None, 11));
    }

    /// A conversation abandoned mid-compaction leaves an observation nothing will ever
    /// claim.
    #[test]
    fn abandoned_observations_are_swept() {
        let seen = CompactionObservations::new();
        seen.record("s1", None, 10, 1_000);
        seen.record("s2", None, 10, 50_000);

        assert_eq!(seen.sweep(60_000, 30_000), 1);
        assert!(!seen.claim("s1", None, 11), "the aged entry was swept");
        assert!(seen.claim("s2", None, 11), "the recent entry survived");
    }

    #[test]
    fn the_map_is_bounded() {
        let seen = CompactionObservations::new();
        for n in 0..(OBSERVATION_CAP + 50) {
            seen.record(&format!("s{n}"), None, n as u64, n as i64);
        }
        assert!(seen.len() <= OBSERVATION_CAP);
    }

    /// Eviction under pressure takes the oldest, so the conversation most likely to
    /// still be mid-compaction is the one kept.
    #[test]
    fn eviction_takes_the_oldest_observation() {
        let seen = CompactionObservations::new();
        for n in 0..OBSERVATION_CAP {
            seen.record(&format!("s{n}"), None, n as u64, 1_000 + n as i64);
        }
        seen.record("newcomer", None, 1, 999_999);

        assert!(
            !seen.claim("s0", None, 5),
            "the oldest entry made room for the newcomer"
        );
        assert!(seen.claim("newcomer", None, 5));
    }
}
