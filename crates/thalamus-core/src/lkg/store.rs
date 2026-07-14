//! The last-known-good store: a lease-guarded sqlite table keyed on
//! `(session_id, identity_hash)` → the last-known-good forwarded bytes.
//!
//! Opened from the daemon-delivered [`StorageDescriptor`] via `cortexkit-store`,
//! so it is single-writer-leased and durable across restarts. The table holds one
//! row per distinct request identity per session, bounded by a per-session cap
//! and a session TTL so a long-lived proxy never accumulates dead-session state.
//!
//! Write discipline (the correctness pin): a row is written ONLY for a forward
//! whose bytes came from a HEALTHY transform decision that the upstream accepted.
//! A degrade-path forward (replay or raw pass-through) is NEVER written — writing
//! it would let a degrade output poison the store. The caller enforces this by
//! only calling [`LkgStore::put`] on a healthy+accepted forward.

use std::sync::Arc;

use cortexkit_store::{Migration, SqliteStore, StorageDescriptor, StoreError};
use rusqlite::OptionalExtension;

/// The maximum number of LKG rows retained per session. On write, the
/// least-recently-seen rows beyond this cap are evicted. Sized to cover the
/// title-generation sub-request + the main request + a few same-turn retries with
/// slack — the LKG value is same-turn retry-resilience, a seconds-wide window.
pub const PER_SESSION_CAP: usize = 8;

/// Rows whose `last_seen_ms` is older than this are evicted on write. Bounds a
/// long-lived proxy's accumulation of dead-session state. 24 hours.
pub const SESSION_TTL_MS: i64 = 24 * 60 * 60 * 1000;

/// On `get`, reject (and delete) rows whose `created_at_ms` is older than this.
/// Same-turn retry resilience during transform-down is seconds-to-minutes wide;
/// `last_seen_ms` is refreshed on every read, so age must use `created_at_ms` only.
pub const SERVE_RETRY_TTL_MS: i64 = 10 * 60 * 1000;

/// The migration namespace for the LKG domain within the module's store.
const LKG_NAMESPACE: &str = "lkg";

const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        statements: "
        CREATE TABLE lkg (
            session_id      TEXT NOT NULL,
            identity_hash   TEXT NOT NULL,
            transformed     BLOB NOT NULL,
            upstream_status INTEGER NOT NULL,
            created_at_ms   INTEGER NOT NULL,
            last_seen_ms    INTEGER NOT NULL,
            PRIMARY KEY (session_id, identity_hash)
        );
        CREATE INDEX lkg_session_recency ON lkg (session_id, last_seen_ms);
    ",
    },
    Migration {
        version: 2,
        statements: "
        ALTER TABLE lkg ADD COLUMN recency_seq INTEGER NOT NULL DEFAULT 0;
        UPDATE lkg SET recency_seq = rowid WHERE recency_seq = 0;
        CREATE INDEX lkg_session_recency_seq
            ON lkg (session_id, last_seen_ms DESC, recency_seq DESC);
    ",
    },
];

/// A stored last-known-good entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LkgEntry {
    pub transformed: Vec<u8>,
    pub upstream_status: u16,
}

/// The LKG store over a SHARED lease-guarded sqlite store. The store is `Arc`d so
/// the LKG table and the mid sidecar ([`crate::mid`]) share ONE leased connection
/// — opening a second store for a second domain would contend the single-writer
/// lease (the module holds exactly one open store for its whole lifetime).
pub struct LkgStore {
    store: Arc<SqliteStore>,
}

impl LkgStore {
    /// Open the store from a resolved descriptor and apply the LKG migrations.
    /// Acquires the single-writer lease; a second live writer is rejected.
    pub fn open(descriptor: &StorageDescriptor) -> Result<Self, StoreError> {
        let store = Arc::new(cortexkit_store::open_sqlite(descriptor)?);
        store.migrate(LKG_NAMESPACE, MIGRATIONS)?;
        Ok(Self { store })
    }

    /// Attach the LKG table to an already-open SHARED store, applying its
    /// migration. Use this when the module opens one store and hands the same
    /// `Arc` to both the LKG table and the mid sidecar.
    pub fn from_shared(store: Arc<SqliteStore>) -> Result<Self, StoreError> {
        store.migrate(LKG_NAMESPACE, MIGRATIONS)?;
        Ok(Self { store })
    }

    /// The shared store handle, so a second domain (the mid sidecar) can attach to
    /// the same leased connection.
    pub fn shared_store(&self) -> Arc<SqliteStore> {
        Arc::clone(&self.store)
    }

    /// Retrieve the last-known-good entry for an exact `(session_id,
    /// identity_hash)`. Bumps `last_seen_ms` so a retrieved entry is treated as
    /// recently-used for retention. Returns `None` on a miss (no partial match).
    pub fn get(
        &self,
        session_id: &str,
        identity_hash: &str,
        now_ms: i64,
    ) -> Result<Option<LkgEntry>, StoreError> {
        self.store.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT transformed, upstream_status, created_at_ms FROM lkg \
                 WHERE session_id = ?1 AND identity_hash = ?2",
            )?;
            let row = stmt
                .query_row((session_id, identity_hash), |r| {
                    Ok((
                        LkgEntry {
                            transformed: r.get::<_, Vec<u8>>(0)?,
                            upstream_status: r.get::<_, i64>(1)? as u16,
                        },
                        r.get::<_, i64>(2)?,
                    ))
                })
                .optional()?;
            let Some((entry, created_at_ms)) = row else {
                return Ok(None);
            };
            if now_ms.saturating_sub(created_at_ms) > SERVE_RETRY_TTL_MS {
                conn.execute(
                    "DELETE FROM lkg WHERE session_id = ?1 AND identity_hash = ?2",
                    (session_id, identity_hash),
                )?;
                return Ok(None);
            }
            conn.execute(
                "UPDATE lkg SET last_seen_ms = ?3 \
                 WHERE session_id = ?1 AND identity_hash = ?2",
                (session_id, identity_hash, now_ms),
            )?;
            Ok(Some(entry))
        })
    }

    /// Write (or refresh) the last-known-good entry for an identity, then apply
    /// retention (TTL sweep + per-session LRU cap). Call this ONLY for a forward
    /// whose bytes came from a healthy transform decision the upstream accepted.
    pub fn put(
        &self,
        session_id: &str,
        identity_hash: &str,
        transformed: &[u8],
        upstream_status: u16,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        self.store.with_conn_fenced(|conn| {
            let recency_seq = next_recency_seq(conn)?;
            conn.execute(
                "INSERT INTO lkg \
                   (session_id, identity_hash, transformed, upstream_status, created_at_ms, last_seen_ms, recency_seq) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?5, ?6) \
                 ON CONFLICT(session_id, identity_hash) DO UPDATE SET \
                   transformed = excluded.transformed, \
                   upstream_status = excluded.upstream_status, \
                   last_seen_ms = excluded.last_seen_ms, \
                   recency_seq = excluded.recency_seq",
                (
                    session_id,
                    identity_hash,
                    transformed,
                    upstream_status as i64,
                    now_ms,
                    recency_seq,
                ),
            )?;

            // TTL sweep: drop any session's rows older than the TTL.
            conn.execute(
                "DELETE FROM lkg WHERE last_seen_ms < ?1",
                (now_ms.saturating_sub(SESSION_TTL_MS),),
            )?;

            // Per-session LRU cap: keep the most-recently-seen PER_SESSION_CAP rows
            // for this session, evict the rest.
            conn.execute(
                "DELETE FROM lkg \
                 WHERE session_id = ?1 AND identity_hash NOT IN ( \
                     SELECT identity_hash FROM lkg WHERE session_id = ?1 \
                     ORDER BY last_seen_ms DESC, recency_seq DESC LIMIT ?2 \
                 )",
                (session_id, PER_SESSION_CAP as i64),
            )?;
            Ok(())
        })
    }

    /// The number of rows stored for a session (for tests/observability).
    pub fn session_row_count(&self, session_id: &str) -> Result<usize, StoreError> {
        self.store.with_conn(|conn| {
            let n: i64 = conn.query_row(
                "SELECT COUNT(*) FROM lkg WHERE session_id = ?1",
                (session_id,),
                |r| r.get(0),
            )?;
            Ok(n as usize)
        })
    }
}

fn next_recency_seq(conn: &rusqlite::Connection) -> rusqlite::Result<i64> {
    let current_max: i64 =
        conn.query_row("SELECT COALESCE(MAX(recency_seq), 0) FROM lkg", [], |r| {
            r.get(0)
        })?;
    current_max.checked_add(1).ok_or_else(|| {
        rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::other(
            "lkg recency sequence overflowed",
        )))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_store::{Isolation, StorageBackend};

    fn temp_descriptor(label: &str) -> (std::path::PathBuf, StorageDescriptor) {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("thalamus-lkg-{label}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("store.db");
        let descriptor = StorageDescriptor {
            module_id: "thalamus".to_string(),
            storage_namespace: "thalamus".to_string(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: path.to_string_lossy().into_owned(),
            },
        };
        (dir, descriptor)
    }

    fn open(label: &str) -> (std::path::PathBuf, LkgStore) {
        let (dir, descriptor) = temp_descriptor(label);
        let store = LkgStore::open(&descriptor).unwrap();
        (dir, store)
    }

    #[test]
    fn put_then_get_round_trips() {
        let (dir, store) = open("roundtrip");
        store
            .put("s1", "hash-a", b"transformed-bytes", 200, 1000)
            .unwrap();
        let got = store.get("s1", "hash-a", 1001).unwrap().unwrap();
        assert_eq!(got.transformed, b"transformed-bytes");
        assert_eq!(got.upstream_status, 200);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn get_miss_is_none_no_partial() {
        let (dir, store) = open("miss");
        store.put("s1", "hash-a", b"x", 200, 1000).unwrap();
        // Different session, same hash → miss. Different hash, same session → miss.
        assert!(store.get("s2", "hash-a", 1001).unwrap().is_none());
        assert!(store.get("s1", "hash-b", 1001).unwrap().is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn per_session_cap_evicts_least_recently_seen() {
        let (dir, store) = open("cap");
        // Insert CAP+2 distinct identities, increasing last_seen each time.
        for i in 0..(PER_SESSION_CAP + 2) {
            store
                .put("s1", &format!("hash-{i}"), b"v", 200, 1000 + i as i64)
                .unwrap();
        }
        assert_eq!(store.session_row_count("s1").unwrap(), PER_SESSION_CAP);
        // The two oldest (hash-0, hash-1) were evicted.
        assert!(store.get("s1", "hash-0", 9999).unwrap().is_none());
        assert!(store.get("s1", "hash-1", 9999).unwrap().is_none());
        // The newest survive.
        assert!(store
            .get("s1", &format!("hash-{}", PER_SESSION_CAP + 1), 9999)
            .unwrap()
            .is_some());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ttl_sweep_evicts_stale_sessions() {
        let (dir, store) = open("ttl");
        // An old entry, then a fresh put far in the future triggers the TTL sweep.
        store.put("old-session", "h", b"v", 200, 1000).unwrap();
        assert_eq!(store.session_row_count("old-session").unwrap(), 1);
        let far_future = 1000 + SESSION_TTL_MS + 1;
        store
            .put("new-session", "h", b"v", 200, far_future)
            .unwrap();
        // The old session's entry aged past the TTL and was swept.
        assert_eq!(store.session_row_count("old-session").unwrap(), 0);
        assert_eq!(store.session_row_count("new-session").unwrap(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn put_rolls_back_when_retention_fails() {
        let (dir, store) = open("put-atomic");
        store.put("old-session", "h", b"v", 200, 1000).unwrap();

        let shared = store.shared_store();
        shared
            .with_conn(|conn| {
                conn.execute_batch(
                    "CREATE TRIGGER fail_ttl_sweep \
                     BEFORE DELETE ON lkg \
                     WHEN OLD.session_id = 'old-session' \
                     BEGIN \
                         SELECT RAISE(FAIL, 'block ttl sweep'); \
                     END;",
                )?;
                Ok(())
            })
            .unwrap();

        let far_future = 1000 + SESSION_TTL_MS + 1;
        let err = store
            .put("new-session", "fresh", b"fresh", 200, far_future)
            .unwrap_err();
        assert!(
            err.to_string().contains("block ttl sweep"),
            "the retention failure must reach the caller"
        );
        assert_eq!(
            store.session_row_count("new-session").unwrap(),
            0,
            "the new row must roll back with the failed retention sweep"
        );
        assert_eq!(store.session_row_count("old-session").unwrap(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn get_bumps_recency_protecting_from_eviction() {
        let (dir, store) = open("recency");
        // Fill to cap.
        for i in 0..PER_SESSION_CAP {
            store
                .put("s1", &format!("hash-{i}"), b"v", 200, 1000 + i as i64)
                .unwrap();
        }
        // Touch the oldest (hash-0) so it becomes most-recently-seen.
        store.get("s1", "hash-0", 5000).unwrap();
        // Insert one more → the now-oldest (hash-1) is evicted, hash-0 survives.
        store.put("s1", "hash-new", b"v", 200, 6000).unwrap();
        assert!(store.get("s1", "hash-0", 7000).unwrap().is_some());
        assert!(store.get("s1", "hash-1", 7000).unwrap().is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn equal_timestamp_puts_keep_the_newest_row() {
        let (dir, store) = open("recency-tie");
        let now = 1000_i64;
        for i in 0..PER_SESSION_CAP {
            store
                .put("s1", &format!("hash-{i}"), b"v", 200, now)
                .unwrap();
        }

        store.put("s1", "hash-new", b"v", 200, now).unwrap();

        assert_eq!(store.session_row_count("s1").unwrap(), PER_SESSION_CAP);
        assert!(
            store.get("s1", "hash-0", now + 1).unwrap().is_none(),
            "the oldest equal-timestamp row should be the eviction victim"
        );
        assert!(
            store.get("s1", "hash-new", now + 1).unwrap().is_some(),
            "the newest equal-timestamp row should survive the cap sweep"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ttl_cutoff_saturates_at_the_numeric_floor() {
        let (dir, store) = open("ttl-floor");
        store.put("s1", "h", b"v", 200, i64::MIN).unwrap();
        assert_eq!(store.session_row_count("s1").unwrap(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn get_propagates_store_errors_not_silent_miss() {
        let (dir, store) = open("get-err");
        store.put("s1", "h", b"v", 200, 1000).unwrap();
        store
            .shared_store()
            .with_conn(|conn| {
                conn.execute_batch("DROP TABLE lkg;")?;
                Ok(())
            })
            .unwrap();
        assert!(
            store.get("s1", "h", 1001).is_err(),
            "a missing table must surface Err, not Ok(None)"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn boot_self_check_pattern_survives_a_restart_past_the_serve_ttl() {
        // Regression: the boot self-check is a write-then-read liveness probe. A FIXED
        // sentinel key persists across restarts, and put's upsert does not refresh
        // created_at_ms, so a restart >SERVE_RETRY_TTL_MS after the first boot would hit
        // the serve-age bound on read-back and fail spuriously. A UNIQUE-PER-BOOT key is
        // always inserted fresh (created_at == now), so its read-back always succeeds
        // regardless of how long the process has been alive or how old prior sentinels
        // are. This test proves the per-boot-key pattern and pins the bug it fixes.
        let (dir, store) = open("boot-self-check");
        let first_boot = 1_000_000_i64;

        // Boot 1: fresh per-boot key, immediate read-back passes.
        let key1 = format!("__self_check__:{first_boot}");
        store
            .put("__boot__", &key1, b"ok", 200, first_boot)
            .unwrap();
        assert_eq!(
            store
                .get("__boot__", &key1, first_boot)
                .unwrap()
                .unwrap()
                .transformed,
            b"ok"
        );

        // Boot 2, well past the serve TTL: a NEW per-boot key still self-checks clean.
        let later = first_boot + SERVE_RETRY_TTL_MS + 60_000;
        let key2 = format!("__self_check__:{later}");
        store.put("__boot__", &key2, b"ok", 200, later).unwrap();
        assert_eq!(
            store
                .get("__boot__", &key2, later)
                .unwrap()
                .unwrap()
                .transformed,
            b"ok",
            "a fresh per-boot sentinel must read back clean no matter the uptime"
        );

        // Contrast — the OLD bug: re-reading the FIRST boot's key at the later time hits
        // the serve-age bound and returns None (this is exactly the spurious self-check
        // failure the per-boot key avoids).
        assert!(
            store.get("__boot__", &key1, later).unwrap().is_none(),
            "a fixed sentinel re-read past the serve bound returns None — the bug"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn get_rejects_entry_past_serve_retry_ttl_by_created_at() {
        let (dir, store) = open("serve-ttl");
        let created = 1_000_000_i64;
        store.put("s1", "h", b"stale", 200, created).unwrap();
        let within = created + SERVE_RETRY_TTL_MS;
        let got = store.get("s1", "h", within).unwrap();
        assert_eq!(got.unwrap().transformed, b"stale");

        store.put("s1", "h2", b"old", 200, created).unwrap();
        let past = created + SERVE_RETRY_TTL_MS + 1;
        assert!(
            store.get("s1", "h2", past).unwrap().is_none(),
            "created_at past the serve bound must not replay"
        );
        assert_eq!(
            store.session_row_count("s1").unwrap(),
            1,
            "stale row deleted on reject"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn put_overwrites_same_identity() {
        let (dir, store) = open("overwrite");
        store.put("s1", "h", b"first", 200, 1000).unwrap();
        store.put("s1", "h", b"second", 201, 1001).unwrap();
        let got = store.get("s1", "h", 1002).unwrap().unwrap();
        assert_eq!(got.transformed, b"second");
        assert_eq!(got.upstream_status, 201);
        assert_eq!(store.session_row_count("s1").unwrap(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
