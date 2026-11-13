//! The provider notice receipt chain stays declared so stores recording it can open.
//! Retention erases a session's rows; no current path reads or writes receipts.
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
