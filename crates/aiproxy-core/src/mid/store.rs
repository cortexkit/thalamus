//! Durable persistence for the per-session mid sidecar.
//!
//! Holds one row per session: the pinned per-message identities (as JSON) and the
//! next free monotonic ordinal. Shares the module's single leased
//! [`SqliteStore`] with the LKG table (an Arc) — opening a second store would
//! contend the single-writer lease.
//!
//! The pin is first-seen-authoritative: [`MidStore::assign_and_persist`] loads
//! the prior pins, runs the pure [`assign_mids`] common-prefix match, and writes
//! the advanced state back in one call, so a message's first-seen `{mid, ordinal}`
//! survives across passes (the no-churn half of the contract) and retired
//! ordinals are never reused (the no-reuse half).

use std::sync::Arc;

use cortexkit_store::{Migration, SqliteStore, StoreError};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::mid::assign::{assign_mids, content_fingerprint, AssignedMid, PinnedMid};

const MID_NAMESPACE: &str = "mid";

const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "
        CREATE TABLE mid_sidecar (
            session_id    TEXT PRIMARY KEY,
            next_ordinal  INTEGER NOT NULL,
            pins_json     TEXT NOT NULL,
            updated_at_ms INTEGER NOT NULL
        );
    ",
}];

/// A serializable pinned entry (the on-disk form of [`PinnedMid`]).
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PinRow {
    ordinal: u64,
    content_fp: String,
}

impl From<&PinnedMid> for PinRow {
    fn from(p: &PinnedMid) -> Self {
        Self {
            ordinal: p.ordinal,
            content_fp: p.content_fp.clone(),
        }
    }
}

impl From<PinRow> for PinnedMid {
    fn from(r: PinRow) -> Self {
        Self {
            ordinal: r.ordinal,
            content_fp: r.content_fp,
        }
    }
}

/// The mid sidecar, over a shared leased sqlite store.
pub struct MidStore {
    store: Arc<SqliteStore>,
}

impl MidStore {
    /// Attach the mid sidecar to an already-open shared store, applying its
    /// migration. The store's single-writer lease is held by whoever opened it.
    pub fn from_shared(store: Arc<SqliteStore>) -> Result<Self, StoreError> {
        store.migrate(MID_NAMESPACE, MIGRATIONS)?;
        Ok(Self { store })
    }

    /// Assign mids from the current messages' pre-computed content fingerprints
    /// (in array order), persisting the advanced pin state for `session_id`. This
    /// is the primary interface: the caller computes fingerprints on whatever
    /// representation it holds, so mid assignment can share one fingerprint basis
    /// with the caller's other content checks. Atomic (load + compute + store under
    /// the store mutex).
    pub fn assign_and_persist_fps(
        &self,
        session_id: &str,
        current_fps: &[String],
        now_ms: i64,
    ) -> Result<Vec<AssignedMid>, StoreError> {
        self.store.with_conn(|conn| {
            let prior = load_pins(conn, session_id)?;
            let next_ordinal = load_next_ordinal(conn, session_id)?;
            let result = assign_mids(&prior, current_fps, next_ordinal);

            let rows: Vec<PinRow> = result.pinned.iter().map(PinRow::from).collect();
            let pins_json = serde_json::to_string(&rows)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            conn.execute(
                "INSERT INTO mid_sidecar (session_id, next_ordinal, pins_json, updated_at_ms) \
                 VALUES (?1, ?2, ?3, ?4) \
                 ON CONFLICT(session_id) DO UPDATE SET \
                   next_ordinal = excluded.next_ordinal, \
                   pins_json = excluded.pins_json, \
                   updated_at_ms = excluded.updated_at_ms",
                (session_id, result.next_ordinal, &pins_json, now_ms),
            )?;
            Ok(result.assigned)
        })
    }

    /// Assign mids directly from message `Value`s (fingerprints them with the
    /// core marker-insensitive [`content_fingerprint`]). Convenience over
    /// [`Self::assign_and_persist_fps`] for callers holding serde values.
    pub fn assign_and_persist(
        &self,
        session_id: &str,
        messages: &[Value],
        now_ms: i64,
    ) -> Result<Vec<AssignedMid>, StoreError> {
        let fps: Vec<String> = messages.iter().map(content_fingerprint).collect();
        self.assign_and_persist_fps(session_id, &fps, now_ms)
    }

    /// The pinned entries for a session (for tests / observability).
    pub fn pins(&self, session_id: &str) -> Result<Vec<PinnedMid>, StoreError> {
        self.store.with_conn(|conn| load_pins(conn, session_id))
    }
}

fn load_pins(conn: &rusqlite::Connection, session_id: &str) -> rusqlite::Result<Vec<PinnedMid>> {
    let json: Option<String> = conn
        .query_row(
            "SELECT pins_json FROM mid_sidecar WHERE session_id = ?1",
            (session_id,),
            |r| r.get(0),
        )
        .ok();
    let Some(json) = json else {
        return Ok(Vec::new());
    };
    let rows: Vec<PinRow> = serde_json::from_str(&json).unwrap_or_default();
    Ok(rows.into_iter().map(PinnedMid::from).collect())
}

fn load_next_ordinal(conn: &rusqlite::Connection, session_id: &str) -> rusqlite::Result<u64> {
    let n: Option<i64> = conn
        .query_row(
            "SELECT next_ordinal FROM mid_sidecar WHERE session_id = ?1",
            (session_id,),
            |r| r.get(0),
        )
        .ok();
    Ok(n.unwrap_or(0) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
    use serde_json::json;

    fn temp_store(label: &str) -> Arc<SqliteStore> {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("aiproxy-mid-{label}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let descriptor = StorageDescriptor {
            module_id: "ai-proxy".to_string(),
            storage_namespace: "aiproxy".to_string(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: dir.join("store.db").to_string_lossy().into_owned(),
            },
        };
        Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap())
    }

    fn msg(text: &str) -> Value {
        json!({"role": "user", "content": text})
    }

    #[test]
    fn assigns_and_persists_across_passes() {
        let store = MidStore::from_shared(temp_store("persist")).unwrap();
        let t1 = store
            .assign_and_persist("s1", &[msg("a"), msg("b")], 1000)
            .unwrap();
        assert_eq!(t1.iter().map(|a| a.ordinal).collect::<Vec<_>>(), vec![0, 1]);

        // Next pass appends; a/b keep their mids, c is fresh — proving the pin
        // survived the round-trip through sqlite.
        let t2 = store
            .assign_and_persist("s1", &[msg("a"), msg("b"), msg("c")], 1001)
            .unwrap();
        assert_eq!(
            t2.iter().map(|a| a.ordinal).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
    }

    #[test]
    fn marker_relocation_does_not_churn_persisted_mid() {
        let store = MidStore::from_shared(temp_store("marker")).unwrap();
        let marked = json!({"role":"user","content":[{"type":"text","text":"t","cache_control":{"type":"ephemeral"}}]});
        let unmarked = json!({"role":"user","content":[{"type":"text","text":"t"}]});
        // Turn 1: message carries the marker (it's last).
        let t1 = store
            .assign_and_persist("s1", &[msg("u0"), marked], 1000)
            .unwrap();
        // Turn 2: a newer message arrives, the marker relocates off the prior last.
        let t2 = store
            .assign_and_persist("s1", &[msg("u0"), unmarked, msg("u2")], 1001)
            .unwrap();
        assert_eq!(
            t2[1].ordinal, t1[1].ordinal,
            "prior last message keeps its mid"
        );
        assert_eq!(t2[2].ordinal, 2);
    }

    #[test]
    fn separate_sessions_are_isolated() {
        let store = MidStore::from_shared(temp_store("iso")).unwrap();
        store.assign_and_persist("s1", &[msg("a")], 1000).unwrap();
        let s2 = store.assign_and_persist("s2", &[msg("z")], 1000).unwrap();
        // s2 starts its own ordinal sequence at 0.
        assert_eq!(s2[0].ordinal, 0);
        assert_eq!(store.pins("s1").unwrap().len(), 1);
        assert_eq!(store.pins("s2").unwrap().len(), 1);
    }
}
