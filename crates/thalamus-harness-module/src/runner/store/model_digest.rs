//! What the model saw of each finished message, as a plugin reports it with each
//! batch: SHA-256 of the canonical form of what the host sends to the model for that
//! message. OpenCode 1's plugin compared these with its host's copies before the first
//! model call after a start, and resynced on any difference. No current host makes
//! that check, so nothing reads them, and an open does not hand them back.
//!
//! Its own namespace, so an older build that doesn't know this table still opens the
//! store.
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

/// A model-view digest the plugin may send: 64 lowercase hex characters.
pub(crate) fn valid(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

impl Tx<'_> {
    /// Record what the model saw of `mid`, replacing an earlier record.
    pub(crate) fn put_model_digest(&self, mid: &str, digest: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT OR REPLACE INTO harness_runner_model_digest(session_ref,mid,digest) VALUES (?1,?2,?3)",
            params![self.session_ref, mid, digest],
        )?;
        Ok(())
    }

    /// Forget every message's model-view digest: a resync replaced the window, and
    /// the plugin reports the digests of the messages it kept.
    pub(crate) fn clear_model_digests(&self) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_model_digest WHERE session_ref=?1",
            [self.session_ref],
        )?;
        Ok(())
    }
}
