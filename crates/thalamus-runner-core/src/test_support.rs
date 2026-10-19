//! Shared test setup: one high-water handle per open store.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, Weak};

use cortexkit_store::SqliteStore;
use thalamus_high_water::{check, Config, HighWater};

use crate::high_water::{repair, FAMILIES};

pub(crate) const MODULE: &str = "runner-core-tests";

/// The file behind an open store, as SQLite reports it.
pub(crate) fn store_path(store: &SqliteStore) -> PathBuf {
    store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT file FROM pragma_database_list WHERE name = 'main'",
                [],
                |row| row.get::<_, String>(0),
            )
        })
        .unwrap()
        .into()
}

/// Run the open check on `store` exactly as a module does at startup.
pub(crate) fn open_high_water(store: &Arc<SqliteStore>) -> Arc<HighWater> {
    let path = store_path(store);
    let config = Config::new(MODULE, &path, FAMILIES);
    check(store, &config)
        .unwrap()
        .finish(store.clone(), repair)
        .unwrap()
}

/// An open store's address, the store, and its handle.
type Registered = (usize, Weak<SqliteStore>, Weak<HighWater>);

/// The handle for `store`, opened on first use. The tag ledger and the engines of one
/// store must share a handle, as they do in a module: two handles would each write the
/// sidecar from their own view of the reservations.
pub(crate) fn high_water(store: &Arc<SqliteStore>) -> Arc<HighWater> {
    static OPEN: Mutex<Vec<Registered>> = Mutex::new(Vec::new());
    let mut open = OPEN.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    open.retain(|(_, store, handle)| store.strong_count() > 0 && handle.strong_count() > 0);
    let key = Arc::as_ptr(store) as usize;
    if let Some(handle) = open
        .iter()
        .find(|(at, live, _)| *at == key && live.upgrade().is_some_and(|s| Arc::ptr_eq(&s, store)))
        .and_then(|(_, _, handle)| handle.upgrade())
    {
        return handle;
    }
    let handle = open_high_water(store);
    open.push((key, Arc::downgrade(store), Arc::downgrade(&handle)));
    handle
}

/// The tag ledger over `store`, with the store's shared handle.
pub(crate) fn ledger(store: Arc<SqliteStore>) -> Result<crate::TagLedger, crate::TagError> {
    let handle = high_water(&store);
    crate::TagLedger::from_shared(store, handle)
}

/// A compaction engine over `store`, with the store's shared handle.
pub(crate) fn engine(
    store: Arc<SqliteStore>,
    session: &str,
) -> Result<crate::compaction::Engine, crate::compaction::Error> {
    let handle = high_water(&store);
    crate::compaction::Engine::open(store, handle, session)
}
