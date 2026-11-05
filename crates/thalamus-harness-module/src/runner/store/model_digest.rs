//! A table of per-message model-view digests that OpenCode 1's plugin compared with its
//! host's copies before the first model call after a start. No current host makes that
//! check, so nothing writes or reads the table any more, and module start deletes the
//! rows earlier builds left ([`super::Store::reclaim_unread_rows`]).
//!
//! The migration that creates it stays, under its own namespace, so every store keeps
//! the schema the shipped chain recorded.
use super::*;

pub(crate) const NAMESPACE: &str = "runner_model_digest";
pub(crate) const VERSION: u32 = 1;

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db
        .migrate(
            NAMESPACE,
            &[cortexkit_store::Migration {
                version: VERSION,
                statements: "CREATE TABLE harness_runner_model_digest (session_ref TEXT NOT NULL, mid TEXT NOT NULL, digest TEXT NOT NULL, PRIMARY KEY(session_ref,mid)) WITHOUT ROWID;",
            }],
        )?
        .store_ahead()
    {
        return Err("runner model digest schema ahead".into());
    }
    Ok(())
}
