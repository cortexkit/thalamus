use cortexkit_store::{RemovalRecord, SqliteStore, StoreError};
use rusqlite::{Connection, Transaction};
use std::ops::Deref;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

/// A report from SQLite itself stays in effect until this store is opened again.
/// This covers the runner's main-store connection calls and the module's lease read.
/// The ledger, bridge, routing, high-water and backup producer also own plain
/// `SqliteStore` handles; their independent calls don't pass through this latch.
#[derive(Clone, Default)]
pub struct DatabaseDamage(Arc<AtomicBool>);

impl DatabaseDamage {
    pub fn detected(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    /// Only call this for this database's own connection, not an error from a harness.
    pub fn observe(&self, error: &StoreError) {
        if error.is_damaged() {
            self.0.store(true, Ordering::Release);
        }
    }
}

scoped_tls::scoped_thread_local!(static LENT: Connection);
scoped_tls::scoped_thread_local!(static LENT_BY: MainDatabase);

/// What the store library makes of an error in one of its own reads.
fn named(error: rusqlite::Error) -> StoreError {
    if cortexkit_store::sqlite_error_is_damaged(&error) {
        StoreError::Damaged(error.to_string())
    } else {
        StoreError::Backend(error.to_string())
    }
}

#[derive(Clone)]
pub(super) struct MainDatabase {
    store: Arc<SqliteStore>,
    pub(super) damage: DatabaseDamage,
}

impl MainDatabase {
    pub(super) fn new(store: Arc<SqliteStore>) -> Self {
        Self {
            store,
            damage: DatabaseDamage::default(),
        }
    }

    fn checked<T>(
        &self,
        f: impl FnOnce(&SqliteStore) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        if self.damage.detected() {
            return Err(StoreError::Damaged(super::super::STORE_DAMAGED.into()));
        }
        f(&self.store).inspect_err(|error| self.damage.observe(error))
    }

    /// [`Self::with_read`] for a reader that needs the transaction itself.
    pub(super) fn with_snapshot<T>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        if self.is_lent() {
            return self.checked(|_| {
                LENT.with(|lent| {
                    let tx = lent.unchecked_transaction();
                    tx.and_then(|tx| f(&tx)).map_err(named)
                })
            });
        }
        self.with_read(|connection| {
            connection.set_prepared_statement_cache_capacity(super::STATEMENTS_KEPT);
            // `with_read` runs this inside a read transaction that it opened, and only opening
            // one yields a `Transaction`. Its own has read nothing yet, so it is ended and this
            // one is opened in its place; the snapshot is still taken by the first query `f`
            // makes. Another is begun afterwards for `with_read` to end.
            connection.execute_batch("COMMIT")?;
            let value = connection.unchecked_transaction().and_then(|tx| f(&tx));
            let begun = connection.execute_batch("BEGIN");
            let value = value?;
            begun?;
            Ok(value)
        })
    }

    /// Lend one read connection to every [`Self::with_snapshot`] that `f` takes on this thread.
    pub(super) fn with_one_connection<T>(&self, f: impl FnOnce() -> T) -> Result<T, StoreError> {
        if self.is_lent() {
            return Ok(f());
        }
        self.with_read(|connection| {
            connection.set_prepared_statement_cache_capacity(super::STATEMENTS_KEPT);
            connection.execute_batch("COMMIT")?;
            let value = LENT_BY.set(self, || LENT.set(connection, f));
            connection.execute_batch("BEGIN")?;
            Ok(value)
        })
    }

    /// Whether this thread has a connection of this store that no snapshot uses right now. A
    /// snapshot inside another one takes a connection of its own.
    fn is_lent(&self) -> bool {
        LENT_BY.is_set()
            && LENT_BY.with(|by| Arc::ptr_eq(&by.store, &self.store))
            && LENT.with(Connection::is_autocommit)
    }

    pub(super) fn with_read<T>(
        &self,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        self.checked(|store| store.with_read(f))
    }

    pub(super) fn with_conn<T>(
        &self,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        self.checked(|store| store.with_conn(f))
    }

    pub(super) fn with_conn_fenced<T>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        self.checked(|store| store.with_conn_fenced(f))
    }

    pub(super) fn remove(
        &self,
        kind: &str,
        ids: Vec<String>,
        erase: impl FnOnce(&Transaction<'_>, &RemovalRecord) -> rusqlite::Result<()>,
    ) -> Result<RemovalRecord, StoreError> {
        self.checked(|store| store.remove(kind, ids, erase))
    }
}

impl Deref for MainDatabase {
    type Target = Arc<SqliteStore>;

    fn deref(&self) -> &Self::Target {
        &self.store
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::{
        stand_in::{fixture, owner},
        Refusal,
    };
    use serde_json::json;
    use std::io::{Seek, SeekFrom, Write};

    #[tokio::test]
    async fn running_store_refuses_sqlite_damage_and_keeps_file() {
        let rig = fixture();
        let owner = owner();
        let reference = owner.session_ref().unwrap();
        let path = rig._dir.path().join("store.db");
        let page = rig
            .store
            .with_conn(|conn| {
                conn.execute_batch(
                    "CREATE TABLE damage_probe(value); INSERT INTO damage_probe VALUES (123)",
                )?;
                let size: i64 = conn.pragma_query_value(None, "page_size", |row| row.get(0))?;
                let root: i64 = conn.query_row(
                    "SELECT rootpage FROM sqlite_schema WHERE name='damage_probe'",
                    [],
                    |row| row.get(0),
                )?;
                let busy: i64 =
                    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))?;
                assert_eq!(busy, 0);
                Ok(u64::try_from((root - 1) * size).unwrap())
            })
            .unwrap();
        {
            let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.seek(SeekFrom::Start(page)).unwrap();
            file.write_all(&[0]).unwrap();
        }
        let damaged = std::fs::read(&path).unwrap();

        let error = rig
            .runner
            .store
            .snapshot(&reference, |tx| {
                tx.tx
                    .query_row("SELECT value FROM damage_probe", [], |row| {
                        row.get::<_, i64>(0)
                    })
            })
            .unwrap_err();
        assert!(
            error
                .downcast_ref::<StoreError>()
                .is_some_and(StoreError::is_damaged),
            "{error}"
        );
        let refusal = rig
            .call(&owner, "session.head", json!({}))
            .await
            .unwrap_err();
        assert_eq!(
            serde_json::to_value(refusal).unwrap(),
            serde_json::to_value(Refusal::store_damaged()).unwrap()
        );
        assert!(rig.runner.database_damage().detected());
        assert_eq!(std::fs::read(&path).unwrap(), damaged);
    }

    #[tokio::test]
    async fn sqlite_damage_in_a_harness_file_is_not_main_store_damage() {
        let rig = fixture();
        let file = rig._dir.path().join("opencode.db");
        std::fs::write(&file, b"this program's file is not a database").unwrap();
        let harness = Connection::open(&file).unwrap();
        let error = harness
            .query_row("SELECT name FROM sqlite_schema", [], |row| {
                row.get::<_, String>(0)
            })
            .unwrap_err();
        assert!(cortexkit_store::sqlite_error_is_damaged(&error));
        let refusal = Refusal::from(Box::new(error) as crate::Error);
        assert_ne!(refusal.code, Refusal::store_damaged().code);
        assert!(!rig.runner.database_damage().detected());
        assert!(rig.call(&owner(), "session.head", json!({})).await.is_ok());
    }
}
