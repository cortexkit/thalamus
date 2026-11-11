//! A Stop accepted while a held host is Unknown is durable before it is answered.
//! The additive `runner_deferred_interrupts` namespace is left untouched by older
//! builds that do not know this table, so placing an older executable stays safe.
//! An intent names one native session on one exact process and never authorizes
//! interrupting a replacement process.
use super::*;
use serde::{Deserialize, Serialize};

pub(crate) const NAMESPACE: &str = "runner_deferred_interrupts";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_runner_deferred_interrupts (session_ref TEXT NOT NULL, run_id TEXT NOT NULL, intent TEXT NOT NULL, PRIMARY KEY(session_ref,run_id)) WITHOUT ROWID;",
}];

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Intent {
    pub run_id: String,
    pub native_session: String,
    pub expected_host: thalamus_harness::process_identity::ProcessIdentity,
    pub restore_epoch: Option<String>,
    pub lineage: String,
}

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner deferred-interrupt schema ahead".into());
    }
    Ok(())
}

impl Intent {
    /// The v1 namespace's native operation key. Keep this derivation unchanged when
    /// reading v1 rows: another module instance must query the very same holder op.
    pub(crate) fn op_id(&self, session_ref: &str) -> String {
        use sha2::Digest;
        let encoded = serde_json::to_vec(&(
            session_ref,
            &self.run_id,
            &self.restore_epoch,
            &self.lineage,
        ))
        .expect("Stop key is JSON");
        format!("thalamus-stop-v1-{:x}", sha2::Sha256::digest(encoded))
    }
}

impl Tx<'_> {
    pub(crate) fn deferred_interrupts(&self) -> rusqlite::Result<Vec<Intent>> {
        let mut statement = self.tx.prepare("SELECT intent FROM harness_runner_deferred_interrupts WHERE session_ref=?1 ORDER BY run_id")?;
        let rows = statement.query_map([self.session_ref], |row| {
            let raw: String = row.get(0)?;
            serde_json::from_str(&raw).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    0,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })
        })?;
        rows.collect()
    }

    pub(crate) fn keep_deferred_interrupt(&self, intent: &Intent) -> rusqlite::Result<()> {
        let raw = serde_json::to_string(intent)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        self.tx.execute("INSERT OR IGNORE INTO harness_runner_deferred_interrupts(session_ref,run_id,intent) VALUES (?1,?2,?3)",params![self.session_ref,intent.run_id,raw])?;
        Ok(())
    }

    pub(crate) fn forget_deferred_interrupt(&self, run_id: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_deferred_interrupts WHERE session_ref=?1 AND run_id=?2",
            params![self.session_ref, run_id],
        )?;
        Ok(())
    }
}
