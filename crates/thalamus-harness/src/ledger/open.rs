//! Open reservations live outside the receipt and deletion chains so rollback builds ignore them.
use super::*;

pub const NAMESPACE: &str = "harness_open";
pub const VERSION: u32 = 1;
pub const MIGRATIONS: &[Migration] = &[Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_open_request (identity TEXT NOT NULL, open_id TEXT NOT NULL, digest TEXT NOT NULL, session TEXT NOT NULL, metadata TEXT NOT NULL, PRIMARY KEY(identity,open_id));",
}];

#[derive(Debug)]
pub struct OpenRecord<T> {
    pub open_id: String,
    pub digest: String,
    pub session: SessionId,
    pub metadata: T,
}

impl Ledger {
    pub fn enable_session_open(&self) -> Result<()> {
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

    /// Reserve the module session before a host can start. The caller serializes opens per identity.
    pub fn reserve_open<T: Serialize>(
        &mut self,
        identity: &str,
        open_id: &str,
        digest: &str,
        session: &SessionId,
        metadata: &T,
    ) -> Result<()> {
        self.fenced(|tx| {
            tx.execute("INSERT INTO harness_open_request(identity,open_id,digest,session,metadata) VALUES (?1,?2,?3,?4,?5)", params![identity,open_id,digest,session.0,serde_json::to_string(metadata)?])?;
            Ok(())
        })
    }

    pub fn open_records<T: serde::de::DeserializeOwned>(
        &self,
        identity: Option<&str>,
    ) -> Result<Vec<OpenRecord<T>>> {
        self.read(|c| {
            let mut q = c.prepare("SELECT open_id,digest,session,metadata FROM harness_open_request WHERE ?1 IS NULL OR identity=?1 ORDER BY session")?;
            let rows = q.query_map([identity], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?)))?;
            rows.map(|r| {
                let (open_id,digest,session,metadata) = r?;
                Ok(OpenRecord {open_id,digest,session:SessionId(session),metadata:serde_json::from_str(&metadata)?})
            }).collect()
        })
    }

    pub fn complete_open<T: Serialize>(
        &mut self,
        identity: &str,
        open_id: &str,
        metadata: &T,
    ) -> Result<()> {
        self.fenced(|tx| {
            tx.execute(
                "UPDATE harness_open_request SET metadata=?3 WHERE identity=?1 AND open_id=?2",
                params![identity, open_id, serde_json::to_string(metadata)?],
            )?;
            Ok(())
        })
    }
}
