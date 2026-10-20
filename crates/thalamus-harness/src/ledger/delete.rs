//! Durable ownership and ordered retirement, isolated from the rollback-sensitive ledger chain.
use super::*;

pub const NAMESPACE: &str = "harness_delete";
pub const VERSION: u32 = 1;
pub const MIGRATIONS: &[Migration] = &[Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_managed_session (session TEXT PRIMARY KEY NOT NULL, owner TEXT NOT NULL, metadata TEXT NOT NULL, deleting INTEGER NOT NULL DEFAULT 0, completed INTEGER NOT NULL DEFAULT 0 CHECK(completed BETWEEN 0 AND 3));",
}];

/// The metadata is a module-owned locator, never an exported agent-data payload.
#[derive(Debug)]
pub struct ManagedSession<T> {
    pub session: SessionId,
    pub metadata: T,
    pub deleting: bool,
    pub completed: u8,
}

impl Ledger {
    /// Read the immutable owner without decoding a possibly damaged module locator.
    pub fn managed_session_owner(&self, session: &SessionId) -> Result<Option<String>> {
        self.read(|c| {
            Ok(c.query_row(
                "SELECT owner FROM harness_managed_session WHERE session=?1",
                [&session.0],
                |r| r.get(0),
            )
            .optional()?)
        })
    }
    /// Install retirement tracking in a separate namespace, so older ledger builds still open.
    pub fn enable_session_deletion(&self) -> Result<()> {
        let outcome = self.store.migrate(NAMESPACE, MIGRATIONS)?;
        if outcome.store_ahead() {
            return Err(LedgerRefusal::SchemaAhead {
                recorded: outcome.recorded,
                supported: outcome.chain_max,
            }
            .into());
        }
        Ok(())
    }

    /// Remember only module-launched sessions. Reopening cannot replace ownership or tombstones.
    pub fn remember_session<T: Serialize>(
        &mut self,
        owner: &str,
        session: &SessionId,
        metadata: &T,
    ) -> Result<()> {
        self.fenced(|tx| {
            tx.execute("INSERT OR IGNORE INTO harness_managed_session(session,owner,metadata) VALUES (?1,?2,?3)", params![session.0, owner, serde_json::to_string(metadata)?])?;
            Ok(())
        })
    }

    /// Caller filtering also applies to tombstones, preventing existence leaks after retirement.
    pub fn managed_sessions<T: serde::de::DeserializeOwned>(
        &self,
        owner: &str,
    ) -> Result<Vec<ManagedSession<T>>> {
        self.read(|c| {
            let mut q = c.prepare("SELECT session,metadata,deleting,completed FROM harness_managed_session WHERE owner=?1 ORDER BY session")?;
            let rows = q.query_map([owner], |r| Ok((r.get::<_,String>(0)?, r.get::<_,String>(1)?, r.get::<_,bool>(2)?, r.get::<_,u8>(3)?)))?;
            rows.map(|r| {
                let (session, metadata, deleting, completed) = r?;
                Ok(ManagedSession { session: SessionId(session), metadata: serde_json::from_str(&metadata)?, deleting, completed })
            }).collect()
        })
    }

    /// Mark the session as retiring before external effects, so a module will refuse reopening it.
    /// The module must serialize retirement with its owner's open and close operations.
    pub fn begin_session_deletion(&mut self, owner: &str, session: &SessionId) -> Result<()> {
        self.fenced(|tx| {
            crate::agent_data::writable(tx, session)?;
            let changed = tx.execute(
                "UPDATE harness_managed_session SET deleting=1 WHERE session=?1 AND owner=?2",
                params![session.0, owner],
            )?;
            if changed != 1 {
                return Err(LedgerError::Sqlite(rusqlite::Error::QueryReturnedNoRows));
            }
            Ok(())
        })
    }

    /// Commit one external step, or atomically forget local rows with the final step.
    /// Callback outbox rows an older build wrote, and agent-data transfer journals,
    /// intentionally outlive it.
    pub fn finish_deletion_step(
        &mut self,
        owner: &str,
        session: &SessionId,
        step: u8,
    ) -> Result<()> {
        self.fenced(|tx| {
            crate::agent_data::writable(tx, session)?;
            let completed: u8 = tx.query_row("SELECT completed FROM harness_managed_session WHERE session=?1 AND owner=?2 AND deleting=1", params![session.0,owner], |r| r.get(0))?;
            if step == 0 || step > 3 || step > completed + 1 {
                return Err(LedgerError::Sqlite(rusqlite::Error::InvalidQuery));
            }
            if step == 3 {
                for table in ["harness_emulated_steer", "harness_delivery", "harness_provider_target", "harness_adapter_checkpoint", "harness_agent_session"] {
                    tx.execute(&format!("DELETE FROM {table} WHERE session=?1"), [&session.0])?;
                }
            }
            tx.execute("UPDATE harness_managed_session SET completed=max(completed,?3),metadata=CASE WHEN ?3=3 THEN 'null' ELSE metadata END WHERE session=?1 AND owner=?2", params![session.0,owner,step])?;
            Ok(())
        })
    }
}
