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

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

/// Maximum instance-token entries retained; least-recently-trafficked parents are
/// evicted when the cap is exceeded.
pub const INSTANCE_MAP_CAP: usize = 10_000;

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
}

impl InstanceMap {
    pub fn new() -> Self {
        Self::default()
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
}
