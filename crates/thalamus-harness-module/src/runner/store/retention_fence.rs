//! A session lifetime fence, independent of the store's process lease.
use rusqlite::Transaction;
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
