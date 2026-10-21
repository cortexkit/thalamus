//! A session lifetime fence, independent of the store's process lease.
use cortexkit_store::{Migration, SqliteStore, StoreError};
use rusqlite::{Connection, OptionalExtension, Transaction};
use std::{ops::Deref, sync::Arc};

pub fn enable(store: &SqliteStore) -> Result<(), StoreError> {
    if store.migrate("runner_retention", &[Migration {
        version: 1,
        statements: "CREATE TABLE runner_retention (session TEXT PRIMARY KEY, generation INTEGER NOT NULL, retired INTEGER NOT NULL);",
    }])?.store_ahead() {
        return Err(StoreError::Backend("runner retention schema ahead".into()));
    }
    Ok(())
}

fn lifetime(conn: &Connection, session: &str) -> rusqlite::Result<(u64, bool)> {
    conn.query_row(
        "SELECT generation,retired FROM runner_retention WHERE session=?1",
        [session],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
}

/// Invalidate every previously opened writer in the tombstone transaction.
pub fn retire(tx: &Transaction<'_>, session: &str) -> rusqlite::Result<()> {
    tx.execute("INSERT INTO runner_retention VALUES (?1,1,1) ON CONFLICT(session) DO UPDATE SET generation=generation+1,retired=1 WHERE retired=0", [session])?;
    Ok(())
}

/// A fresh admission may write again, but cannot make old writer tokens valid.
pub fn activate(tx: &Transaction<'_>, session: &str) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO runner_retention VALUES (?1,0,0) ON CONFLICT(session) DO UPDATE SET retired=0",
        [session],
    )?;
    Ok(())
}

/// All engine writes pass through this wrapper, including writes after an async wait.
pub(crate) struct SessionStore {
    store: Arc<SqliteStore>,
    session: String,
    generation: u64,
}
impl SessionStore {
    pub(crate) fn open(store: Arc<SqliteStore>, session: &str) -> Result<Self, StoreError> {
        enable(&store)?;
        let generation = store.with_read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT generation FROM runner_retention WHERE session=?1",
                    [session],
                    |r| r.get(0),
                )
                .optional()?
                .unwrap_or(0))
        })?;
        Ok(Self {
            store,
            session: session.into(),
            generation,
        })
    }

    pub(crate) fn with_conn_fenced<T>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        self.write(false, f)
    }

    pub(crate) fn erase<T>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        self.write(true, f)
    }

    fn write<T>(
        &self,
        allow_retired: bool,
        f: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        self.store.with_conn_fenced(|tx| {
            let (generation, retired) = match lifetime(tx, &self.session) {
                Ok(value) => value,
                Err(rusqlite::Error::QueryReturnedNoRows) => (0, false),
                Err(error) => return Err(error),
            };
            if generation != self.generation || (retired && !allow_retired) {
                return Err(rusqlite::Error::InvalidParameterName(
                    "retired session writer".into(),
                ));
            }
            f(tx)
        })
    }
}
impl Deref for SessionStore {
    type Target = SqliteStore;
    fn deref(&self) -> &SqliteStore {
        &self.store
    }
}
