//! The switch for test behaviour that would act by itself once compiled in.
//!
//! Most of the runner's test seams (counters, hooks, pauses) do nothing until a test
//! arms them, so the harness module's tests compile them in through the `test-seams`
//! feature. A few would act unasked, such as exporting to a shared test folder instead
//! of the data home. Those consult [`on`]: always true in the runner's own unit tests,
//! as before the runner had its own crate; in a `test-seams` build (the harness
//! module's tests, and the module binary those tests launch) false until a test calls
//! [`switch_on`], so that binary behaves like a shipped one.

#[cfg(all(feature = "test-seams", not(test)))]
static ON: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether the self-acting test behaviour acts in this process.
pub fn on() -> bool {
    #[cfg(test)]
    return true;
    #[cfg(not(test))]
    ON.load(std::sync::atomic::Ordering::SeqCst)
}

/// Turn the self-acting test behaviour on for the rest of this process. A test that
/// relies on it calls this first; it never turns off again, matching the time when the
/// behaviour was simply compiled into every test of the crate.
#[cfg(feature = "test-seams")]
pub fn switch_on() {
    #[cfg(not(test))]
    ON.store(true, std::sync::atomic::Ordering::SeqCst);
}

/// Where `store` holds any twelve characters of `secret` in a row: the name of a table, or one
/// of its files, whose free pages and log frames keep what no table shows any more. `None` when
/// it holds none.
#[cfg(any(test, feature = "test-seams"))]
pub fn holds_a_piece(store: &cortexkit_store::SqliteStore, secret: &str) -> Option<String> {
    use rusqlite::types::ValueRef;
    let found = |bytes: &[u8]| {
        let text = String::from_utf8_lossy(bytes);
        let mut pieces = secret.as_bytes().windows(12);
        pieces.any(|piece| text.contains(std::str::from_utf8(piece).expect("a plain secret")))
    };
    let search = |conn: &rusqlite::Connection| -> rusqlite::Result<Option<String>> {
        let tables: Vec<String> = conn
            .prepare("SELECT name FROM sqlite_master WHERE type='table'")?
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        assert!(tables.len() > 50, "{tables:?}");
        for table in tables {
            let mut rows = conn.prepare(&format!("SELECT * FROM \"{table}\""))?;
            let columns = rows.column_count();
            let mut rows = rows.query([])?;
            while let Some(row) = rows.next()? {
                for at in 0..columns {
                    if let ValueRef::Text(bytes) | ValueRef::Blob(bytes) = row.get_ref(at)? {
                        if found(bytes) {
                            return Ok(Some(format!("table {table}, column {at}")));
                        }
                    }
                }
            }
        }
        let main = "SELECT file FROM pragma_database_list WHERE name='main'";
        let file: String = conn.query_row(main, [], |row| row.get(0))?;
        for ending in ["", "-wal"] {
            let path = format!("{file}{ending}");
            let bytes = std::fs::read(&path).expect("the store has this file");
            assert!(!bytes.is_empty(), "{path}");
            if found(&bytes) {
                return Ok(Some(path));
            }
        }
        Ok(None)
    };
    store.with_read(search).expect("the store can be read")
}
