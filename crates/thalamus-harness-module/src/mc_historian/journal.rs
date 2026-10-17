//! Saves claim tokens, child IDs and lifecycle states in the module's SQLite
//! store before the plugin is allowed to start provider work.
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "CREATE TABLE harness_historian_claim (
        binding TEXT NOT NULL, run_id TEXT NOT NULL, attempt INTEGER NOT NULL,
        token TEXT NOT NULL, child TEXT, state TEXT NOT NULL,
        PRIMARY KEY(binding, run_id, attempt));",
}];

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Claim {
    pub run_id: String,
    pub attempt: u64,
    pub token: String,
    pub child: Option<String>,
    pub state: String,
}

pub struct Journal(Arc<SqliteStore>);
impl Journal {
    pub fn open(store: Arc<SqliteStore>) -> Result<Arc<Self>, crate::Error> {
        if store
            .migrate("harness_historian", MIGRATIONS)?
            .store_ahead()
        {
            return Err("harness_historian_schema_ahead".into());
        }
        Ok(Arc::new(Self(store)))
    }

    pub fn save(&self, binding: &str, claim: &Claim) -> Result<(), crate::Error> {
        self.0.with_conn(|conn| {
            conn.execute(
                "INSERT INTO harness_historian_claim(binding,run_id,attempt,token,child,state)
                 VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(binding,run_id,attempt)
                 DO UPDATE SET child=excluded.child,state=excluded.state WHERE token=excluded.token",
                params![binding, claim.run_id, claim.attempt, claim.token, claim.child, claim.state],
            )?;
            Ok(())
        })?;
        Ok(())
    }

    pub fn unfinished(&self, binding: &str) -> Result<Option<Claim>, crate::Error> {
        Ok(self.0.with_conn(|conn| {
            conn.query_row(
                "SELECT run_id,attempt,token,child,state FROM harness_historian_claim
                 WHERE binding=?1 AND state NOT IN ('retired','completed') ORDER BY rowid LIMIT 1",
                [binding],
                |r| {
                    Ok(Claim {
                        run_id: r.get(0)?,
                        attempt: r.get(1)?,
                        token: r.get(2)?,
                        child: r.get(3)?,
                        state: r.get(4)?,
                    })
                },
            )
            .optional()
        })?)
    }
}
