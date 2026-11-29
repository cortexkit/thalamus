//! Durable billing boundaries for native scenario forks, including unadopted copies.

use super::{decode, encode, harness_content::ContentLocator, SqliteStore, Tx};
use crate::sqlite_integer::{read_u64, sql_i64};
use crate::Error;
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};

pub(crate) const NAMESPACE: &str = "runner_scenario_copies";
pub(crate) const VERSION: u32 = 1;

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, &[cortexkit_store::Migration {
        version: VERSION,
        statements: "CREATE TABLE harness_runner_scenario_copy (native TEXT PRIMARY KEY, session_ref TEXT NOT NULL UNIQUE, imported_through_seq INTEGER NOT NULL CHECK(imported_through_seq >= 0), copied_at_ms INTEGER NOT NULL, caller_principal TEXT NOT NULL) WITHOUT ROWID;",
    }])?.store_ahead() {
        return Err("runner scenario copies schema ahead".into());
    }
    Ok(())
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct Copy {
    pub(crate) native: String,
    pub(crate) session_ref: String,
    pub(crate) imported_through_seq: u64,
    pub(crate) copied_at_ms: u64,
    pub(crate) caller_principal: subc_protocol::Principal,
    #[serde(skip)]
    pub(crate) content: Option<ContentLocator>,
}

pub(crate) fn all(conn: &rusqlite::Connection) -> rusqlite::Result<Vec<Copy>> {
    conn.prepare("SELECT native, c.session_ref, imported_through_seq, copied_at_ms, caller_principal, s.locator
                  FROM harness_runner_scenario_copy c
                  LEFT JOIN harness_runner_content_source s ON s.session_ref=c.session_ref ORDER BY native")?
        .query_map([], |row| Ok(Copy {
            native: row.get(0)?, session_ref: row.get(1)?, imported_through_seq: read_u64(row, 2)?,
            copied_at_ms: read_u64(row, 3)?, caller_principal: decode(&row.get::<_, String>(4)?)?,
            content: row.get::<_, Option<String>>(5)?.as_deref().map(decode).transpose()?,
        }))?.collect()
}

impl Tx<'_> {
    pub(crate) fn put_scenario_copy(&self, copy: &Copy) -> rusqlite::Result<()> {
        self.tx.execute("INSERT INTO harness_runner_scenario_copy(native,session_ref,imported_through_seq,copied_at_ms,caller_principal) VALUES(?1,?2,?3,?4,?5)",
            rusqlite::params![copy.native, copy.session_ref, sql_i64(copy.imported_through_seq)?, sql_i64(copy.copied_at_ms)?, encode(&copy.caller_principal)?])?;
        if let Some(content) = &copy.content {
            self.put_content_locator(content)?;
        }
        Ok(())
    }

    pub(crate) fn scenario_copy_content(&self) -> rusqlite::Result<Option<ContentLocator>> {
        let encoded: Option<String> = self.tx.query_row(
            "SELECT s.locator FROM harness_runner_content_source s
             JOIN harness_runner_scenario_copy c ON c.session_ref=s.session_ref WHERE c.session_ref=?1",
            [self.session_ref],
            |row| row.get(0),
        ).optional()?;
        encoded.as_deref().map(decode).transpose()
    }
}
