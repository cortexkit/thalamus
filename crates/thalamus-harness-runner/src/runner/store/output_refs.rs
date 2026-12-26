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

/// A reference's record, found through the index, which triggers keep in sync with the
/// sets. A migration rebuilding the set table must recreate those triggers. Several sets
/// of one session holding
/// the same id resolve to the first set by id, as a scan of the sets in key order would.
pub(crate) const RECORD_BY_REF: &str = "SELECT json_extract(s.records, '$[' || i.position || ']')
    FROM harness_runner_output_ref_id i
    JOIN harness_runner_output_ref_set s ON s.session_ref=i.session_ref AND s.set_id=i.set_id
    WHERE i.session_ref=?1 AND i.ref_id=?2 ORDER BY i.set_id LIMIT 1";

/// `?4` bytes of a snapshot from byte `?3` (counted from 1), cut by SQLite so the rest of
/// the snapshot never leaves the store.
pub(crate) const CONTENT_RANGE: &str = "SELECT substr(content,?3,?4) FROM harness_runner_output_ref_content WHERE session_ref=?1 AND sha256=?2";

/// The reference work a reply owes from the transaction that stores it until
/// its sets are written, kept in the request table under the reply's id. Resolving reads
/// other messages from the host, so it runs after the reply's batch commits and may fail;
/// this row is what a retry, or the next start, finds the work by.
#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct Owed {
    /// When the host stamped the reply, which finds the request that wrote it.
    pub created: Option<u64>,
    /// The plan whose frozen catalog names the reference slots of the reply's calls.
    pub plan_id: String,
    /// The request that wrote the reply, once found: when it was rendered and the part
    /// numbers it showed the model. A session keeps only its latest few requests, so a
    /// retry long after the reply resolves against this copy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writing: Option<(u64, crate::neutral::views::Shown)>,
}

impl Store {
    /// The sessions with reference work owed, which an earlier process may have left.
    #[track_caller]
    pub(crate) fn output_ref_work_sessions(&self) -> Result<Vec<String>, Error> {
        let _timing = super::WriterTiming::new("");
        Ok(self.db.with_conn(|c| {
            let mut query = c.prepare("SELECT DISTINCT session_ref FROM harness_runner_output_ref_request WHERE mid<>'' ORDER BY session_ref")?;
            let sessions = query
                .query_map([], |row| row.get::<_, String>(0))?
                .collect();
            sessions
        })?)
    }
}

impl Tx<'_> {
    pub(crate) fn capture_output_ref_request(
        &self,
        session: &super::super::SessionRecord,
    ) -> rusqlite::Result<()> {
        let request = Request {
            render_tags: session.render_tags,
            lineage: session.lineage.clone(),
            plan_id: session.plan_identity.clone().unwrap_or_default(),
            ..Default::default()
        };
        self.tx.execute("INSERT INTO harness_runner_output_ref_request VALUES (?1,'',?2) ON CONFLICT(session_ref,mid) DO UPDATE SET request=excluded.request", params![self.session_ref, encode(&request)?])?;
        Ok(())
    }

    /// Note that reply `mid` owes `work`; a note already there is kept.
    pub(crate) fn owe_output_refs(&self, mid: &str, work: &Owed) -> rusqlite::Result<()> {
        self.tx
            .prepare_cached(
                "INSERT OR IGNORE INTO harness_runner_output_ref_request VALUES (?1,?2,?3)",
            )?
            .execute(params![self.session_ref, mid, encode(work)?])?;
        Ok(())
    }

    /// Whether any message of the session still owes reference work.
    pub(crate) fn owes_output_refs(&self) -> rusqlite::Result<bool> {
        self.tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM harness_runner_output_ref_request WHERE session_ref=?1 AND mid<>'')")?.query_row(params![self.session_ref], |row| row.get(0))
    }

    /// Whether message `mid` still owes reference work.
    pub fn owes_output_refs_for(&self, mid: &str) -> rusqlite::Result<bool> {
        self.tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM harness_runner_output_ref_request WHERE session_ref=?1 AND mid=?2)")?.query_row(params![self.session_ref, mid], |row| row.get(0))
    }

    /// The replies that owe reference work, by id, with what each owes.
    pub(crate) fn owed_output_refs(&self) -> rusqlite::Result<Vec<(String, Owed)>> {
        let mut query = self.tx.prepare("SELECT mid, request FROM harness_runner_output_ref_request WHERE session_ref=?1 AND mid<>'' ORDER BY mid")?;
        let owed = query
            .query_map(params![self.session_ref], |row| {
                Ok((row.get::<_, String>(0)?, decode(&row.get::<_, String>(1)?)?))
            })?
            .collect();
        owed
    }

    /// Replace what reply `mid` owes, if it still owes anything.
    pub(crate) fn still_owe_output_refs(&self, mid: &str, work: &Owed) -> rusqlite::Result<()> {
        self.tx.execute(
            "UPDATE harness_runner_output_ref_request SET request=?3 WHERE session_ref=?1 AND mid=?2",
            params![self.session_ref, mid, encode(work)?],
        )?;
        Ok(())
    }

    pub(crate) fn finish_output_ref_request(&self, mid: &str) -> rusqlite::Result<()> {
        self.tx
            .prepare_cached(
                "DELETE FROM harness_runner_output_ref_request WHERE session_ref=?1 AND mid=?2",
            )?
            .execute(params![self.session_ref, mid])?;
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
        let inserted = self
            .tx
            .prepare_cached(
                "INSERT OR IGNORE INTO harness_runner_output_ref_set VALUES (?1,?2,?3,?4,?5,?6)",
            )?
            .execute(params![
                self.session_ref,
                descriptor.set_id,
                descriptor.mid,
                descriptor.call_key.as_deref().unwrap_or(""),
                encode(descriptor)?,
                encode(&resolution.records)?
            ])?;
        if inserted != 0 {
            for (digest, content) in &resolution.snapshots {
                self.tx
                    .prepare_cached(
                        "INSERT OR IGNORE INTO harness_runner_output_ref_content VALUES (?1,?2,?3)",
                    )?
                    .execute(params![self.session_ref, digest, content])?;
            }
        }
        Ok(())
    }

    pub(crate) fn output_ref_records(&self, set_id: &str) -> rusqlite::Result<Option<Vec<Record>>> {
        self.tx.query_row("SELECT records FROM harness_runner_output_ref_set WHERE session_ref=?1 AND set_id=?2",
            params![self.session_ref, set_id], |row| decode(&row.get::<_, String>(0)?)).optional()
    }

    pub fn output_ref_descriptors(&self, mid: &str) -> rusqlite::Result<Vec<Descriptor>> {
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
        self.tx
            .query_row(RECORD_BY_REF, params![self.session_ref, ref_id], |row| {
                decode(&row.get::<_, String>(0)?)
            })
            .optional()
    }

    /// At most `length` bytes of the session's snapshot `digest` from byte `start`.
    pub(crate) fn output_ref_content_range(
        &self,
        digest: &str,
        start: u64,
        length: u64,
    ) -> rusqlite::Result<Option<Vec<u8>>> {
        let from = i64::try_from(start.saturating_add(1)).unwrap_or(i64::MAX);
        let length = i64::try_from(length).unwrap_or(i64::MAX);
        self.tx
            .query_row(
                CONTENT_RANGE,
                params![self.session_ref, digest, from, length],
                |row| row.get(0),
            )
            .optional()
    }

    pub(crate) fn copy_output_ref_catalog(&self, from: &str, to: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_output_ref_catalog \
             SELECT session_ref,?3,catalog FROM harness_runner_output_ref_catalog \
             WHERE session_ref=?1 AND plan_id=?2",
            params![self.session_ref, from, to],
        )?;
        Ok(())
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
