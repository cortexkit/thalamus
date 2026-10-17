//! Saves each dream attempt's credential, hidden child ID and lifecycle state in
//! the module's SQLite store before the plugin may create or prompt a child, so a
//! restarted module can retire that child before claiming anything else.
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension};
use std::sync::Arc;

const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "CREATE TABLE harness_dreamer_claim (
        binding TEXT NOT NULL, entry_id TEXT NOT NULL, token TEXT NOT NULL,
        child_id TEXT NOT NULL, claimant_epoch TEXT NOT NULL, host_child TEXT,
        state TEXT NOT NULL, started INTEGER NOT NULL, deadline_ms INTEGER NOT NULL,
        claim_deadline_ms INTEGER NOT NULL,
        PRIMARY KEY(binding, entry_id));",
}];

#[derive(Clone, PartialEq, Eq)]
pub struct Claim {
    pub credential: super::wire::Credential,
    pub host_child: Option<String>,
    /// `claimed`, `opened`, `started`, `completing`, `retiring`, `draining`, or
    /// the terminal `cleaned`.
    pub state: String,
    /// Set before the plugin is told to send the prompt; never cleared.
    pub started: bool,
    pub deadline_ms: i64,
    pub claim_deadline_ms: i64,
}
impl std::fmt::Debug for Claim {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Claim")
            .field("credential", &self.credential)
            .field("host_child", &self.host_child)
            .field("state", &self.state)
            .field("started", &self.started)
            .finish_non_exhaustive()
    }
}

pub struct Journal(Arc<SqliteStore>);
impl Journal {
    pub fn open(store: Arc<SqliteStore>) -> Result<Arc<Self>, crate::Error> {
        if store.migrate("harness_dreamer", MIGRATIONS)?.store_ahead() {
            return Err("harness_dreamer_schema_ahead".into());
        }
        Ok(Arc::new(Self(store)))
    }

    /// A row's token never changes: an update carrying another token is ignored,
    /// so a stale writer cannot rebind an entry to a different attempt.
    pub fn save(&self, binding: &str, claim: &Claim) -> Result<(), crate::Error> {
        let c = &claim.credential;
        self.0.with_conn(|conn| {
            conn.execute(
                "INSERT INTO harness_dreamer_claim(binding,entry_id,token,child_id,claimant_epoch,
                     host_child,state,started,deadline_ms,claim_deadline_ms)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10) ON CONFLICT(binding,entry_id)
                 DO UPDATE SET host_child=excluded.host_child,state=excluded.state,
                     started=excluded.started,claim_deadline_ms=excluded.claim_deadline_ms
                 WHERE token=excluded.token",
                params![
                    binding,
                    c.entry_id,
                    c.token,
                    c.child_id,
                    c.claimant_epoch,
                    claim.host_child,
                    claim.state,
                    claim.started,
                    claim.deadline_ms,
                    claim.claim_deadline_ms
                ],
            )?;
            Ok(())
        })?;
        Ok(())
    }

    pub fn unfinished(&self, binding: &str) -> Result<Option<Claim>, crate::Error> {
        Ok(self.0.with_conn(|conn| {
            conn.query_row(
                "SELECT entry_id,token,child_id,claimant_epoch,host_child,state,started,
                        deadline_ms,claim_deadline_ms FROM harness_dreamer_claim
                 WHERE binding=?1 AND state <> 'cleaned' ORDER BY rowid LIMIT 1",
                [binding],
                |r| {
                    Ok(Claim {
                        credential: super::wire::Credential {
                            entry_id: r.get(0)?,
                            token: r.get(1)?,
                            child_id: r.get(2)?,
                            claimant_epoch: r.get(3)?,
                        },
                        host_child: r.get(4)?,
                        state: r.get(5)?,
                        started: r.get(6)?,
                        deadline_ms: r.get(7)?,
                        claim_deadline_ms: r.get(8)?,
                    })
                },
            )
            .optional()
        })?)
    }
}
