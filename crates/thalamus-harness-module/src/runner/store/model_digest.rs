//! What the model saw of each finished message, so a host start can tell whether one
//! changed while the host was stopped (llm-runner 4.2).
//!
//! The plugin reports each message's model-view digest with it: SHA-256 of the
//! canonical form of what OpenCode sends to the model for that message, leaving out
//! what OpenCode rewrites afterwards for its own bookkeeping (a user message's summary,
//! for example). The runner keeps it by message id, which a later lineage keeps across
//! a cut, and hands the window's digests to the plugin when it opens. Before its first
//! model call the plugin compares them with OpenCode's current copies, and any
//! difference goes through resync, which starts a new lineage.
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

    /// The model-view digests of `lineage`'s stored window, by message id: only
    /// messages whose digest the plugin reported. One pass over the window, made once
    /// per open.
    pub(crate) fn window_model_digests(
        &self,
        lineage: &str,
    ) -> rusqlite::Result<serde_json::Map<String, serde_json::Value>> {
        let mut statement = self.tx.prepare_cached(
            "SELECT e.mid, d.digest FROM harness_runner_entry e
             JOIN harness_runner_model_digest d ON d.session_ref=e.session_ref AND d.mid=e.mid
             WHERE e.session_ref=?1 AND e.lineage=?2",
        )?;
        let rows = statement.query_map(params![self.session_ref, lineage], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        rows.map(|row| row.map(|(mid, digest)| (mid, serde_json::Value::String(digest))))
            .collect()
    }
}
