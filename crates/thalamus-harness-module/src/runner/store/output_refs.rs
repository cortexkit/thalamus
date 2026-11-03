//! Reference sets are immutable session content, independent of the retained window.
use super::*;
use cortexkit_role_llm_runner::output_refs::{Descriptor, Record, Resolution};

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct Request {
    pub render_tags: bool,
    pub lineage: String,
    pub plan_id: String,
    pub numbers: std::collections::BTreeMap<u64, (String, String)>,
}

pub(crate) const NAMESPACE: &str = "runner_output_refs";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_runner_output_ref_set (
        session_ref TEXT NOT NULL, set_id TEXT NOT NULL, mid TEXT NOT NULL,
        call_key TEXT NOT NULL, descriptor TEXT NOT NULL, records TEXT NOT NULL,
        PRIMARY KEY(session_ref,set_id), UNIQUE(session_ref,mid,call_key)) WITHOUT ROWID;
    CREATE TABLE harness_runner_output_ref_content (
        session_ref TEXT NOT NULL, sha256 TEXT NOT NULL, content BLOB NOT NULL,
        PRIMARY KEY(session_ref,sha256)) WITHOUT ROWID;
    CREATE TABLE harness_runner_output_ref_request (
        session_ref TEXT NOT NULL, mid TEXT NOT NULL, request TEXT NOT NULL,
        PRIMARY KEY(session_ref,mid)) WITHOUT ROWID;
    CREATE TABLE harness_runner_output_ref_catalog (
        session_ref TEXT NOT NULL, plan_id TEXT NOT NULL, catalog TEXT NOT NULL,
        PRIMARY KEY(session_ref,plan_id)) WITHOUT ROWID;",
}];

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner output references schema ahead".into());
    }
    Ok(())
}

impl Tx<'_> {
    pub(crate) fn capture_output_ref_request(
        &self,
        session: &super::super::SessionRecord,
        through: &str,
    ) -> rusqlite::Result<()> {
        let mut request = Request {
            render_tags: session.render_tags,
            lineage: session.lineage.clone(),
            plan_id: session.plan_identity.clone().unwrap_or_default(),
            ..Default::default()
        };
        self.tx.execute("INSERT INTO harness_runner_output_ref_request VALUES (?1,'',?2) ON CONFLICT(session_ref,mid) DO UPDATE SET request=excluded.request", params![self.session_ref, encode(&request)?])?;
        Ok(())
    }

    pub(crate) fn bind_output_ref_request(&self, mid: &str) -> rusqlite::Result<()> {
        self.tx.execute("INSERT OR IGNORE INTO harness_runner_output_ref_request SELECT session_ref,?2,request FROM harness_runner_output_ref_request WHERE session_ref=?1 AND mid=''", params![self.session_ref, mid])?;
        Ok(())
    }

    pub(crate) fn output_ref_request(&self, mid: &str) -> rusqlite::Result<Option<Request>> {
        self.tx.query_row("SELECT request FROM harness_runner_output_ref_request WHERE session_ref=?1 AND mid=?2", params![self.session_ref, mid], |row| decode(&row.get::<_, String>(0)?)).optional()
    }

    pub(crate) fn finish_output_ref_request(&self, mid: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_output_ref_request WHERE session_ref=?1 AND mid=?2",
            params![self.session_ref, mid],
        )?;
        Ok(())
    }

    pub(crate) fn remove_output_refs(&self, mid: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_output_ref_set WHERE session_ref=?1 AND mid=?2",
            params![self.session_ref, mid],
        )?;
        self.tx.execute(
            "DELETE FROM harness_runner_output_ref_request WHERE session_ref=?1 AND mid=?2",
            params![self.session_ref, mid],
        )?;
        Ok(())
    }

    pub(crate) fn put_output_ref_set(
        &self,
        descriptor: &Descriptor,
        resolution: &Resolution,
    ) -> rusqlite::Result<()> {
        if !descriptor.check(&resolution.records) {
            return Err(rusqlite::Error::InvalidQuery);
        }
        let inserted = self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_output_ref_set VALUES (?1,?2,?3,?4,?5,?6)",
            params![
                self.session_ref,
                descriptor.set_id,
                descriptor.mid,
                descriptor.call_key.as_deref().unwrap_or(""),
                encode(descriptor)?,
                encode(&resolution.records)?
            ],
        )?;
        if inserted != 0 {
            for (digest, content) in &resolution.snapshots {
                self.tx.execute(
                    "INSERT OR IGNORE INTO harness_runner_output_ref_content VALUES (?1,?2,?3)",
                    params![self.session_ref, digest, content],
                )?;
            }
        }
        Ok(())
    }

    pub(crate) fn output_ref_records(&self, set_id: &str) -> rusqlite::Result<Option<Vec<Record>>> {
        self.tx.query_row("SELECT records FROM harness_runner_output_ref_set WHERE session_ref=?1 AND set_id=?2",
            params![self.session_ref, set_id], |row| decode(&row.get::<_, String>(0)?)).optional()
    }

    pub(crate) fn output_ref_descriptors(&self, mid: &str) -> rusqlite::Result<Vec<Descriptor>> {
        let mut query = self.tx.prepare("SELECT descriptor FROM harness_runner_output_ref_set WHERE session_ref=?1 AND mid=?2 ORDER BY call_key")?;
        let values = query
            .query_map(params![self.session_ref, mid], |row| {
                decode(&row.get::<_, String>(0)?)
            })?
            .collect();
        values
    }

    pub(crate) fn output_ref_record(&self, ref_id: &str) -> rusqlite::Result<Option<Record>> {
        // Scope the record lookup before asking the content store for any digest.
        self.tx.query_row("SELECT value FROM harness_runner_output_ref_set, json_each(records) WHERE session_ref=?1 AND json_extract(value,'$.ref_id')=?2",
            params![self.session_ref, ref_id], |row| decode(&row.get::<_, String>(0)?)).optional()
    }

    pub(crate) fn output_ref_content(&self, digest: &str) -> rusqlite::Result<Option<Vec<u8>>> {
        self.tx.query_row("SELECT content FROM harness_runner_output_ref_content WHERE session_ref=?1 AND sha256=?2",
            params![self.session_ref, digest], |row| row.get(0)).optional()
    }

    pub(crate) fn put_output_ref_catalog<T: Serialize>(
        &self,
        plan_id: &str,
        catalog: &T,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_output_ref_catalog VALUES (?1,?2,?3)",
            params![self.session_ref, plan_id, encode(catalog)?],
        )?;
        Ok(())
    }

    pub(crate) fn output_ref_catalog<T: DeserializeOwned + Default>(
        &self,
        plan_id: &str,
    ) -> rusqlite::Result<T> {
        Ok(self.tx.query_row("SELECT catalog FROM harness_runner_output_ref_catalog WHERE session_ref=?1 AND plan_id=?2",
            params![self.session_ref, plan_id], |row| decode(&row.get::<_, String>(0)?)).optional()?.unwrap_or_default())
    }
}
