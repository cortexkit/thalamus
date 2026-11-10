//! Per-push receipts, independent of the batch in which a provider offered a notice.
//! Kept in a separate migration chain so older builds can still open the store.
//! Keys are recorded from this build on; legacy batch send IDs are not backfilled.
use super::*;

pub(crate) const NAMESPACE: &str = "runner_provider_notice_keys";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_runner_provider_notice_key (session_ref TEXT NOT NULL, provider TEXT NOT NULL, notice_key TEXT NOT NULL CHECK(length(notice_key)>0), PRIMARY KEY(session_ref,provider,notice_key)) WITHOUT ROWID;",
}];

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner provider notice key schema ahead".into());
    }
    Ok(())
}

impl Tx<'_> {
    pub(crate) fn provider_notice_keys(
        &self,
        provider: &str,
    ) -> rusqlite::Result<std::collections::HashSet<String>> {
        self.tx
            .prepare("SELECT notice_key FROM harness_runner_provider_notice_key WHERE session_ref=?1 AND provider=?2")?
            .query_map(params![self.session_ref, provider], |row| row.get(0))?
            .collect()
    }

    /// Written by the transaction that accepts the notice's send, never before it.
    pub(crate) fn take_provider_notice_keys(
        &self,
        provider: &str,
        keys: &[String],
    ) -> rusqlite::Result<()> {
        let mut insert = self.tx.prepare("INSERT OR IGNORE INTO harness_runner_provider_notice_key(session_ref,provider,notice_key) VALUES (?1,?2,?3)")?;
        for key in keys {
            insert.execute(params![self.session_ref, provider, key])?;
        }
        #[cfg(test)]
        hold_commit(self.tx);
        Ok(())
    }
}

#[cfg(test)]
type CommitHold = (
    tokio::sync::oneshot::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);
#[cfg(test)]
static COMMIT_HOLDS: std::sync::LazyLock<Mutex<HashMap<String, CommitHold>>> =
    std::sync::LazyLock::new(Default::default);

/// Pause the next notice-key write on this store before its transaction commits.
#[cfg(test)]
pub(crate) fn hold_next_commit(
    path: &std::path::Path,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    COMMIT_HOLDS
        .lock()
        .unwrap()
        .insert(path.to_str().unwrap().to_owned(), (entered, held));
    (waiting, release)
}

#[cfg(test)]
fn hold_commit(tx: &Transaction<'_>) {
    let hold = COMMIT_HOLDS.lock().unwrap().remove(tx.path().unwrap());
    if let Some((entered, release)) = hold {
        entered.send(()).unwrap();
        release
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("notice commit was not released");
    }
}
