//! The instance-token → conversation-key map backing `session.resolve`.
//!
//! MCP tool calls (magic-context's `ctx_*` facade) carry no conversation identity —
//! the subc-mcp shim's session is synthetic per process. To scope a tool call to the
//! human's ACTIVE Claude Code conversation, magic-context resolves a per-launch
//! `instance_token` (minted by the CC launch wrapper, carried on every request as the
//! `x-ck-instance` header) to the conversation key that traffic binds under. This map
//! is that lookup.
//!
//! It is populated ONLY by PARENT requests (a subagent's turn carries the same
//! instance token but must never become the resolution target — the human drives the
//! parent, and `ctx_*` is the human's context), so `session.resolve` structurally
//! returns the parent, never a subagent. The value is the parent's CURRENT-epoch
//! conversation key, refreshed every parent request, so a `/clear` (which bumps the
//! epoch) updates the map to the new lineage on the same turn.
//!
//! In-memory and per-launch: the token is a live-launch correlation, not durable
//! state (a proxy restart drops the map, and the harness reconnects and re-warms it on
//! its next request). Bounded by an idle sweep so a dead launch's entry ages out, and
//! by a count cap so high-cardinality launches cannot grow RAM without bound.
//!
//! The map also remembers which conversation made each tool call. Claude Code's head
//! conversation and its subagents share one MCP connection, so a tool call arriving at
//! a module carries no sign of which of them made it; only the provider response that
//! asked for the call does. The response tee records each `tool_use` id it streams back
//! under the request's instance token and conversation session string (see
//! [`crate::identity::conversation_session`]), and `session.resolve` with a
//! `tool_use_id` answers from that record. The ids and session strings are held in
//! memory only and are never logged except at debug level, with the id hashed.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use sha2::{Digest, Sha256};

/// Maximum instance-token entries retained; least-recently-trafficked parents are
/// evicted when the cap is exceeded.
pub const INSTANCE_MAP_CAP: usize = 10_000;

/// Maximum conversation sessions whose tool calls are remembered. One launch has a
/// head and a handful of subagents, so this matches the instance cap with headroom for
/// subagents; the least recently trafficked sessions go first, taking their calls.
pub const TOOL_USE_SESSION_CAP: usize = 4 * INSTANCE_MAP_CAP;

/// Maximum tool calls remembered at once. A busy conversation makes a few thousand
/// calls in the half hour a record is kept, so this leaves room for many at once while
/// bounding memory if something floods the stream with tool blocks.
pub const TOOL_USE_RECORD_CAP: usize = 100_000;

/// The longest tool_use id that is recorded. Provider ids are about 30 characters; a
/// longer value is never recorded, so asking about one is answered at once.
pub const MAX_TOOL_USE_ID_LEN: usize = 256;

/// A resolved instance entry: the conversation key and lineage epoch that the
/// instance's PARENT traffic binds under, plus its latest parent refresh time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceEntry {
    pub conversation_key: String,
    pub epoch: u64,
    pub last_traffic_ms: i64,
}

/// A cloneable handle to the instance-token → conversation-key map.
#[derive(Debug, Clone, Default)]
pub struct InstanceMap {
    inner: Arc<Mutex<HashMap<String, InstanceEntry>>>,
    tool_uses: Arc<ToolUseIndex>,
}

/// Which conversation made each tool call, and a wake-up for answers waiting on one.
#[derive(Debug, Default)]
struct ToolUseIndex {
    state: Mutex<ToolUseState>,
    /// Signalled after every new record, so a `session.resolve` waiting for an id that
    /// has not streamed past yet wakes as soon as it does instead of polling.
    recorded: tokio::sync::Notify,
}

#[derive(Debug, Default)]
struct ToolUseState {
    /// tool_use id → the conversation whose response carried it.
    calls: HashMap<String, ToolUseCall>,
    /// instance token → session string → that session's last traffic time. A record
    /// lives as long as its session keeps traffic, plus the idle TTL.
    sessions: HashMap<String, HashMap<String, i64>>,
}

#[derive(Debug)]
struct ToolUseCall {
    conversation: Arc<ConversationRef>,
    recorded_ms: i64,
}

/// One conversation under one launch: the pair a tool call is recorded against.
#[derive(Debug, PartialEq, Eq)]
struct ConversationRef {
    instance_token: String,
    session: String,
}

/// Records the tool calls one response asks for against the conversation that sent
/// the request. Built per request by [`InstanceMap::tool_use_recorder`].
#[derive(Debug, Clone)]
pub struct ToolUseRecorder {
    index: Arc<ToolUseIndex>,
    conversation: Arc<ConversationRef>,
}

/// The answer to `session.resolve` asked about one tool call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToolUseResolution {
    /// The conversation session string the call was recorded under.
    Session(String),
    /// No conversation can be named for the call.
    Unresolved(UnresolvedReason),
}

/// Why a tool call could not be bound to a conversation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnresolvedReason {
    /// The instance is known but no call with this id was recorded under it in time.
    /// Also the answer for an id recorded under a different instance, so one launch
    /// learns nothing about another's calls.
    UnknownToolUse,
    /// Nothing at all is known about this instance token.
    UnknownInstance,
}

impl UnresolvedReason {
    /// The `reason` string `session.resolve` reports.
    pub fn as_str(self) -> &'static str {
        match self {
            UnresolvedReason::UnknownToolUse => "unknown_tool_use",
            UnresolvedReason::UnknownInstance => "unknown_instance",
        }
    }
}

/// A short, one-way label for a tool_use id, for debug logs only. The id itself is
/// conversation data and is never written to a log.
fn hashed_id(tool_use_id: &str) -> String {
    let digest = Sha256::digest(tool_use_id.as_bytes());
    digest[..6]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

impl ToolUseRecorder {
    /// Record that the response for this recorder's request asked for `tool_use_id`,
    /// and wake any `session.resolve` waiting for it. An empty or oversized id is
    /// ignored: it can never be asked about successfully.
    pub fn record(&self, tool_use_id: &str, now_ms: i64) {
        if tool_use_id.is_empty() || tool_use_id.len() > MAX_TOOL_USE_ID_LEN {
            return;
        }
        {
            let mut state = self.index.state();
            let session_added = state.touch(&self.conversation, now_ms);
            state.calls.insert(
                tool_use_id.to_string(),
                ToolUseCall {
                    conversation: Arc::clone(&self.conversation),
                    recorded_ms: now_ms,
                },
            );
            state.enforce_caps(session_added);
        }
        tracing::debug!(
            target: "thalamus.session_resolve",
            tool_use = %hashed_id(tool_use_id),
            "recorded a tool call's conversation"
        );
        self.index.recorded.notify_waiters();
    }
}

impl ToolUseIndex {
    /// Take the state, including after a panic elsewhere, for the same reason as
    /// [`InstanceMap::entries`]: every record is built before it is inserted.
    fn state(&self) -> std::sync::MutexGuard<'_, ToolUseState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl ToolUseState {
    fn touch(&mut self, conversation: &ConversationRef, now_ms: i64) -> bool {
        let sessions = self
            .sessions
            .entry(conversation.instance_token.clone())
            .or_default();
        match sessions.get_mut(&conversation.session) {
            Some(last) => {
                *last = (*last).max(now_ms);
                false
            }
            None => {
                sessions.insert(conversation.session.clone(), now_ms);
                true
            }
        }
    }

    fn session_known(&self, conversation: &ConversationRef) -> bool {
        self.sessions
            .get(&conversation.instance_token)
            .is_some_and(|sessions| sessions.contains_key(&conversation.session))
    }

    /// Drop calls whose session is no longer tracked.
    fn drop_orphaned_calls(&mut self) {
        let sessions = &self.sessions;
        self.calls.retain(|_, call| {
            sessions
                .get(&call.conversation.instance_token)
                .is_some_and(|known| known.contains_key(&call.conversation.session))
        });
    }

    /// Keep both maps under their caps. Eviction runs down to nine tenths of a cap so
    /// a map that sits at its cap is not re-sorted on every insert. Sessions are only
    /// counted when one was just added, since that is the only way their number grows.
    fn enforce_caps(&mut self, session_added: bool) {
        let session_count: usize = if session_added {
            self.sessions.values().map(HashMap::len).sum()
        } else {
            0
        };
        if session_count > TOOL_USE_SESSION_CAP {
            let mut by_recency: Vec<(String, String, i64)> = self
                .sessions
                .iter()
                .flat_map(|(token, sessions)| {
                    sessions
                        .iter()
                        .map(move |(session, last)| (token.clone(), session.clone(), *last))
                })
                .collect();
            by_recency.sort_by_key(|(_, _, last)| *last);
            let excess = session_count - TOOL_USE_SESSION_CAP * 9 / 10;
            for (token, session, _) in by_recency.into_iter().take(excess) {
                if let Some(sessions) = self.sessions.get_mut(&token) {
                    sessions.remove(&session);
                    if sessions.is_empty() {
                        self.sessions.remove(&token);
                    }
                }
            }
            self.drop_orphaned_calls();
        }
        if self.calls.len() > TOOL_USE_RECORD_CAP {
            let mut by_age: Vec<(String, i64)> = self
                .calls
                .iter()
                .map(|(id, call)| (id.clone(), call.recorded_ms))
                .collect();
            by_age.sort_by_key(|(_, recorded)| *recorded);
            let excess = self.calls.len() - TOOL_USE_RECORD_CAP * 9 / 10;
            for (id, _) in by_age.into_iter().take(excess) {
                self.calls.remove(&id);
            }
        }
    }
}

impl InstanceMap {
    pub fn new() -> Self {
        Self::default()
    }

    /// A recorder for the tool calls one request's response asks for, made under
    /// `instance_token` by the conversation named `session` (built by
    /// [`crate::identity::conversation_session`]). Creating it counts as that
    /// conversation's traffic, so its earlier calls stay resolvable while it is active.
    pub fn tool_use_recorder(
        &self,
        instance_token: &str,
        session: &str,
        now_ms: i64,
    ) -> ToolUseRecorder {
        let conversation = Arc::new(ConversationRef {
            instance_token: instance_token.to_string(),
            session: session.to_string(),
        });
        {
            let mut state = self.tool_uses.state();
            let session_added = state.touch(&conversation, now_ms);
            state.enforce_caps(session_added);
        }
        ToolUseRecorder {
            index: Arc::clone(&self.tool_uses),
            conversation,
        }
    }

    /// The session string `tool_use_id` was recorded under, only when it was recorded
    /// under this same instance token.
    fn recorded_session(&self, instance_token: &str, tool_use_id: &str) -> Option<String> {
        let state = self.tool_uses.state();
        let call = state.calls.get(tool_use_id)?;
        if call.conversation.instance_token != instance_token
            || !state.session_known(&call.conversation)
        {
            return None;
        }
        Some(call.conversation.session.clone())
    }

    /// Whether anything is known about this instance token: a parent mapping, or a
    /// conversation that has sent traffic under it.
    fn instance_known(&self, instance_token: &str) -> bool {
        // The two locks are taken one after the other, never together.
        if self.entries().contains_key(instance_token) {
            return true;
        }
        self.tool_uses.state().sessions.contains_key(instance_token)
    }

    /// Answer which conversation made the tool call `tool_use_id` under
    /// `instance_token`.
    ///
    /// Claude Code cannot run a tool before the response block asking for it has
    /// streamed past the tee, so the id is normally already recorded. If it is not,
    /// this waits up to `wait` for it to be recorded, woken by each new record rather
    /// than polling, and then answers unresolved. An unknown instance is answered at
    /// once: its conversations have sent no traffic, so no call of theirs can arrive.
    /// An id recorded under another instance is treated exactly like an unknown id,
    /// including the wait, so the answer reveals nothing about other launches.
    pub async fn resolve_tool_use(
        &self,
        instance_token: &str,
        tool_use_id: &str,
        wait: Duration,
    ) -> ToolUseResolution {
        if !self.instance_known(instance_token) {
            return ToolUseResolution::Unresolved(UnresolvedReason::UnknownInstance);
        }
        if tool_use_id.is_empty() || tool_use_id.len() > MAX_TOOL_USE_ID_LEN {
            return ToolUseResolution::Unresolved(UnresolvedReason::UnknownToolUse);
        }
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            // Register for the wake-up BEFORE looking, so a record landing between the
            // look and the wait still wakes this caller.
            let recorded = self.tool_uses.recorded.notified();
            tokio::pin!(recorded);
            recorded.as_mut().enable();
            if let Some(session) = self.recorded_session(instance_token, tool_use_id) {
                return ToolUseResolution::Session(session);
            }
            if tokio::time::timeout_at(deadline, recorded).await.is_err() {
                break;
            }
        }
        tracing::debug!(
            target: "thalamus.session_resolve",
            tool_use = %hashed_id(tool_use_id),
            "tool call was not recorded in time"
        );
        ToolUseResolution::Unresolved(UnresolvedReason::UnknownToolUse)
    }

    /// Forget tool calls whose conversation has had no traffic for `idle_ttl_ms`
    /// before `now_ms`. Returns the number of calls forgotten.
    pub fn sweep_idle_tool_uses(&self, now_ms: i64, idle_ttl_ms: i64) -> usize {
        let mut state = self.tool_uses.state();
        state.sessions.retain(|_, sessions| {
            sessions.retain(|_, last| now_ms.saturating_sub(*last) < idle_ttl_ms);
            !sessions.is_empty()
        });
        let before = state.calls.len();
        state.drop_orphaned_calls();
        before - state.calls.len()
    }

    /// The number of tool calls currently remembered (for tests / observability).
    pub fn tool_use_count(&self) -> usize {
        self.tool_uses.state().calls.len()
    }

    /// Upsert the mapping for a PARENT request: `instance_token` now resolves to
    /// `conversation_key` (the parent's current-epoch key), refreshing the traffic
    /// timestamp. A lower lineage epoch is ignored so a late pre-clear publisher
    /// cannot regress a token to an abandoned key. Called ONLY for parent
    /// (agent-id-absent) requests, so a subagent never overwrites the parent's entry.
    pub fn upsert_parent(
        &self,
        instance_token: &str,
        conversation_key: &str,
        epoch: u64,
        now_ms: i64,
    ) {
        // MidStore's resolve-publish mutex is the outer lock. This map lock is a
        // leaf acquired only after the connection mutex is released: local
        // compare/insert/cap work only, with no await, callback, or MidStore call.
        let mut entries = self.entries();
        if entries
            .get(instance_token)
            .is_some_and(|stored| epoch < stored.epoch)
        {
            return;
        }
        entries.insert(
            instance_token.to_string(),
            InstanceEntry {
                conversation_key: conversation_key.to_string(),
                epoch,
                last_traffic_ms: now_ms,
            },
        );
        Self::enforce_cap(&mut entries);
    }

    /// Take the map, including after a thread panicked while holding it.
    ///
    /// Each entry is built before it is inserted, so a panic can leave an update missing
    /// but never half-applied: there is no invariant that refusing the data would protect.
    /// Refusing it is also not the safe direction. `resolve` reports an unavailable map
    /// exactly as it reports an unknown token, so every lookup would answer "no such
    /// instance" while the mapping sat in memory -- and callers treat that answer as
    /// authoritative, scoping later work to nothing rather than retrying.
    fn entries(&self) -> std::sync::MutexGuard<'_, HashMap<String, InstanceEntry>> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Drop least-recently-trafficked entries when the map exceeds [`INSTANCE_MAP_CAP`].
    fn enforce_cap(map: &mut HashMap<String, InstanceEntry>) {
        if map.len() <= INSTANCE_MAP_CAP {
            return;
        }
        let mut by_recency: Vec<(String, i64)> = map
            .iter()
            .map(|(k, e)| (k.clone(), e.last_traffic_ms))
            .collect();
        by_recency.sort_by_key(|(_, ts)| *ts);
        let excess = map.len() - INSTANCE_MAP_CAP;
        for (token, _) in by_recency.into_iter().take(excess) {
            map.remove(&token);
        }
    }

    /// Resolve an instance token to its parent conversation entry. Exact-match only;
    /// `None` for an unknown token (magic-context surfaces "launch via the wrapper").
    /// Read-only — never mints.
    pub fn resolve(&self, instance_token: &str) -> Option<InstanceEntry> {
        self.entries().get(instance_token).cloned()
    }

    /// Evict entries whose last parent traffic is older than `idle_ttl_ms` before
    /// `now_ms`. Returns the number of entries evicted.
    pub fn sweep_idle(&self, now_ms: i64, idle_ttl_ms: i64) -> usize {
        let mut entries = self.entries();
        let before = entries.len();
        entries.retain(|_, entry| now_ms.saturating_sub(entry.last_traffic_ms) < idle_ttl_ms);
        before - entries.len()
    }

    /// The number of tracked instances (for tests / observability).
    pub fn len(&self) -> usize {
        self.entries().len()
    }

    /// Whether the map is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {

    /// A panic elsewhere does not retire the map.
    ///
    /// Every reader here reports an unavailable map exactly as it reports an empty one, so
    /// declining a poisoned lock would not degrade visibly: `resolve` would answer "no such
    /// instance" for every token, `len` would report zero, and the sweep would report
    /// nothing evicted -- a map that looks idle and healthy while still holding live
    /// mappings. Since a panic can leave an entry missing but never half-written, the data
    /// is taken instead.
    ///
    /// The pre-poison assertions are the known-positive: without them a map that never
    /// stored anything would satisfy the rest.
    #[test]
    fn a_panic_elsewhere_does_not_retire_the_map() {
        let map = InstanceMap::new();
        map.upsert_parent("token", "session", 0, 1_000);
        assert_eq!(
            map.len(),
            1,
            "nothing was stored, so nothing can be survived"
        );
        assert!(map.resolve("token").is_some(), "the mapping was not stored");

        let inner = Arc::clone(&map.inner);
        let panicked = std::thread::spawn(move || {
            let _held = inner.lock().unwrap();
            panic!("a request task panicked while holding this map");
        })
        .join();
        assert!(
            panicked.is_err(),
            "the thread did not panic, so the lock is not poisoned"
        );
        assert!(map.inner.is_poisoned(), "the lock was not left poisoned");

        assert_eq!(
            map.resolve("token").map(|e| e.conversation_key),
            Some("session".to_string()),
            "the mapping became unresolvable, which callers read as an unknown instance"
        );
        assert_eq!(
            map.len(),
            1,
            "the map reported itself empty while holding an entry"
        );

        map.upsert_parent("second", "session-2", 0, 2_000);
        assert_eq!(map.len(), 2, "later mappings were silently dropped");
        assert_eq!(
            map.sweep_idle(9_999_999, 1),
            2,
            "the sweep stopped evicting"
        );
    }
    use super::*;

    #[test]
    fn upsert_then_resolve_exact() {
        let m = InstanceMap::new();
        m.upsert_parent("tok-1", "sid", 0, 1000);
        assert_eq!(
            m.resolve("tok-1"),
            Some(InstanceEntry {
                conversation_key: "sid".to_string(),
                epoch: 0,
                last_traffic_ms: 1000,
            })
        );
        // Unknown token → none (never a fuzzy match).
        assert_eq!(m.resolve("tok-unknown"), None);
    }

    #[test]
    fn parent_refresh_updates_key_and_timestamp() {
        // A /clear bumps the epoch → the parent's next request upserts the NEW key,
        // and session.resolve then returns the current lineage, not the stale one.
        let m = InstanceMap::new();
        m.upsert_parent("tok-1", "sid", 0, 1000);
        m.upsert_parent("tok-1", "sid\u{241f}1783420000000", 1, 2000);
        let e = m.resolve("tok-1").unwrap();
        assert_eq!(e.conversation_key, "sid\u{241f}1783420000000");
        assert_eq!(e.epoch, 1);
        assert_eq!(e.last_traffic_ms, 2000);
    }

    #[test]
    fn late_older_epoch_cannot_regress_a_cleared_lineage() {
        let map = InstanceMap::new();
        map.upsert_parent("tok", "session\u{241f}new", 1, 200);
        map.upsert_parent("tok", "session", 0, 300);

        let entry = map.resolve("tok").unwrap();
        assert_eq!(entry.conversation_key, "session\u{241f}new");
        assert_eq!(entry.epoch, 1);
        assert_eq!(entry.last_traffic_ms, 200);
    }

    #[test]
    fn genuinely_higher_clear_epoch_updates_the_mapping() {
        let map = InstanceMap::new();
        map.upsert_parent("tok", "session", 0, 100);
        map.upsert_parent("tok", "session\u{241f}new", 2, 200);

        let entry = map.resolve("tok").unwrap();
        assert_eq!(entry.conversation_key, "session\u{241f}new");
        assert_eq!(entry.epoch, 2);
        assert_eq!(entry.last_traffic_ms, 200);
    }

    #[test]
    fn cap_evicts_least_recently_trafficked() {
        let m = InstanceMap::new();
        for i in 0..=INSTANCE_MAP_CAP {
            m.upsert_parent(&format!("tok-{i}"), "sid", 0, i as i64);
        }
        assert_eq!(m.len(), INSTANCE_MAP_CAP);
        assert!(m.resolve(&format!("tok-{INSTANCE_MAP_CAP}")).is_some());
        assert!(m.resolve("tok-0").is_none(), "oldest token is LRU-evicted");
        assert!(m.resolve("tok-1").is_some());
    }

    #[test]
    fn idle_sweep_evicts_only_stale_entries() {
        let m = InstanceMap::new();
        m.upsert_parent("live", "sid-a", 0, 10_000);
        m.upsert_parent("dead", "sid-b", 0, 1_000);
        // TTL 5s: at t=10_000, "dead" (age 9000) evicts, "live" (age 0) survives.
        let evicted = m.sweep_idle(10_000, 5_000);
        assert_eq!(evicted, 1);
        assert!(m.resolve("live").is_some());
        assert!(m.resolve("dead").is_none());
    }

    use crate::identity::{conversation_session, AgentClass};

    const WAIT: Duration = Duration::from_secs(5);

    fn head(map: &InstanceMap, token: &str, now_ms: i64) -> ToolUseRecorder {
        let session = conversation_session("sess-1", &AgentClass::Parent).unwrap();
        map.tool_use_recorder(token, &session, now_ms)
    }

    fn subagent(map: &InstanceMap, token: &str, now_ms: i64) -> ToolUseRecorder {
        let session = conversation_session("sess-1", &AgentClass::Subagent("a1b2".into())).unwrap();
        map.tool_use_recorder(token, &session, now_ms)
    }

    fn session(answer: &str) -> ToolUseResolution {
        ToolUseResolution::Session(answer.to_string())
    }

    const UNKNOWN_TOOL_USE: ToolUseResolution =
        ToolUseResolution::Unresolved(UnresolvedReason::UnknownToolUse);

    /// A call the head's response asked for resolves to the head's bare session id.
    #[tokio::test(start_paused = true)]
    async fn head_tool_call_resolves_to_the_head_session() {
        let map = InstanceMap::new();
        head(&map, "tok", 1_000).record("toolu_head", 1_000);
        assert_eq!(
            map.resolve_tool_use("tok", "toolu_head", WAIT).await,
            session("sess-1")
        );
    }

    /// A subagent shares the head's session id and instance token, so only the agent id
    /// keeps its calls from being answered with the head's conversation.
    #[tokio::test(start_paused = true)]
    async fn subagent_tool_call_resolves_to_its_own_session() {
        let map = InstanceMap::new();
        head(&map, "tok", 1_000).record("toolu_head", 1_000);
        subagent(&map, "tok", 1_000).record("toolu_sub", 1_000);
        assert_eq!(
            map.resolve_tool_use("tok", "toolu_sub", WAIT).await,
            session("sess-1/a1b2"),
            "a subagent's call was answered with another conversation"
        );
        assert_eq!(
            map.resolve_tool_use("tok", "toolu_head", WAIT).await,
            session("sess-1")
        );
    }

    /// An id never recorded is waited for the full wait, then answered unresolved.
    #[tokio::test(start_paused = true)]
    async fn unknown_tool_use_waits_then_answers_unresolved() {
        let map = InstanceMap::new();
        head(&map, "tok", 1_000).record("toolu_known", 1_000);
        let started = tokio::time::Instant::now();
        assert_eq!(
            map.resolve_tool_use("tok", "toolu_never", WAIT).await,
            UNKNOWN_TOOL_USE
        );
        assert_eq!(
            started.elapsed(),
            WAIT,
            "the answer did not wait for the id to be recorded"
        );
    }

    /// An id recorded while a caller is waiting for it wakes that caller with the answer,
    /// before the wait runs out.
    #[tokio::test(start_paused = true)]
    async fn tool_use_recorded_mid_wait_resolves() {
        let map = InstanceMap::new();
        let recorder = subagent(&map, "tok", 1_000);
        let started = tokio::time::Instant::now();
        let waiting = {
            let map = map.clone();
            tokio::spawn(async move { map.resolve_tool_use("tok", "toolu_late", WAIT).await })
        };
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!waiting.is_finished(), "the caller did not wait for the id");
        recorder.record("toolu_late", 2_000);
        assert_eq!(waiting.await.unwrap(), session("sess-1/a1b2"));
        assert!(
            started.elapsed() < WAIT,
            "the record did not wake the waiting caller"
        );
    }

    /// A call recorded under one launch is unknown to every other launch, and the answer
    /// takes as long as for an id nobody recorded, so it reveals nothing.
    #[tokio::test(start_paused = true)]
    async fn tool_use_recorded_under_another_instance_is_unknown() {
        let map = InstanceMap::new();
        head(&map, "tok-a", 1_000).record("toolu_a", 1_000);
        head(&map, "tok-b", 1_000);
        let started = tokio::time::Instant::now();
        assert_eq!(
            map.resolve_tool_use("tok-b", "toolu_a", WAIT).await,
            UNKNOWN_TOOL_USE,
            "one launch was answered with another launch's conversation"
        );
        assert_eq!(
            started.elapsed(),
            WAIT,
            "the answer did not wait as long as for an id nobody recorded"
        );
        assert_eq!(
            map.resolve_tool_use("tok-a", "toolu_a", WAIT).await,
            session("sess-1")
        );
    }

    /// A token nothing has been seen under is answered at once: no conversation of it
    /// has sent traffic, so none of its calls can be recorded later.
    #[tokio::test(start_paused = true)]
    async fn unknown_instance_is_answered_at_once() {
        let map = InstanceMap::new();
        head(&map, "tok", 1_000).record("toolu_x", 1_000);
        let started = tokio::time::Instant::now();
        assert_eq!(
            map.resolve_tool_use("tok-other", "toolu_x", WAIT).await,
            ToolUseResolution::Unresolved(UnresolvedReason::UnknownInstance)
        );
        assert_eq!(started.elapsed(), Duration::ZERO);
        // A token known only from a parent mapping is a known instance.
        map.upsert_parent("tok-parent", "sess-9", 0, 1_000);
        assert_eq!(
            map.resolve_tool_use("tok-parent", "toolu_x", Duration::ZERO)
                .await,
            UNKNOWN_TOOL_USE
        );
    }

    /// A record lives while its conversation has traffic, and is forgotten once that
    /// conversation has been idle for the TTL; other conversations are unaffected.
    #[tokio::test(start_paused = true)]
    async fn tool_use_records_expire_after_their_session_goes_idle() {
        const TTL: i64 = 30 * 60 * 1000;
        let map = InstanceMap::new();
        head(&map, "tok", 0).record("toolu_head_old", 0);
        subagent(&map, "tok", 0).record("toolu_sub", 0);
        // The head keeps talking; the subagent has finished.
        head(&map, "tok", 20 * 60 * 1000);

        assert_eq!(map.sweep_idle_tool_uses(TTL - 1, TTL), 0);
        assert_eq!(map.sweep_idle_tool_uses(40 * 60 * 1000, TTL), 1);
        assert_eq!(map.tool_use_count(), 1);
        assert_eq!(
            map.resolve_tool_use("tok", "toolu_sub", Duration::ZERO)
                .await,
            UNKNOWN_TOOL_USE,
            "an idle subagent's call outlived its TTL"
        );
        assert_eq!(
            map.resolve_tool_use("tok", "toolu_head_old", Duration::ZERO)
                .await,
            session("sess-1"),
            "a live head's earlier call was forgotten"
        );

        assert_eq!(map.sweep_idle_tool_uses(20 * 60 * 1000 + TTL, TTL), 1);
        assert_eq!(map.tool_use_count(), 0);
        assert_eq!(
            map.resolve_tool_use("tok", "toolu_head_old", Duration::ZERO)
                .await,
            ToolUseResolution::Unresolved(UnresolvedReason::UnknownInstance)
        );
    }

    /// The number of remembered calls is bounded; the oldest go first.
    #[test]
    fn tool_use_records_are_capped_oldest_first() {
        let map = InstanceMap::new();
        let recorder = head(&map, "tok", 0);
        for i in 0..=TOOL_USE_RECORD_CAP {
            recorder.record(&format!("toolu_{i}"), i as i64);
        }
        assert_eq!(map.tool_use_count(), TOOL_USE_RECORD_CAP * 9 / 10);
        assert!(map
            .recorded_session("tok", &format!("toolu_{TOOL_USE_RECORD_CAP}"))
            .is_some());
        assert!(map.recorded_session("tok", "toolu_0").is_none());
    }

    /// The number of remembered conversations is bounded too, and evicting one takes
    /// its calls with it.
    #[test]
    fn tool_use_sessions_are_capped_least_recent_first() {
        let map = InstanceMap::new();
        map.tool_use_recorder("tok", "oldest", 0)
            .record("toolu_oldest", 0);
        for i in 1..=TOOL_USE_SESSION_CAP {
            map.tool_use_recorder("tok", &format!("s-{i}"), i as i64);
        }
        assert!(map.recorded_session("tok", "toolu_oldest").is_none());
        assert_eq!(map.tool_use_count(), 0);
        let sessions: usize = map
            .tool_uses
            .state()
            .sessions
            .values()
            .map(HashMap::len)
            .sum();
        assert_eq!(sessions, TOOL_USE_SESSION_CAP * 9 / 10);
    }
}
