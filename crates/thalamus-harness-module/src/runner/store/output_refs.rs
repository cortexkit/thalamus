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
        if session.render_tags {
            use thalamus_runner_core::computed::{
                AnchorSource, Basis, Counted, Numbering, PartRef,
            };
            let has_anchor: bool = self.tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='runner_tag_anchor')", [], |row| row.get(0))?;
            let (checkpoint, cut) = if has_anchor {
                self.tx
                    .query_row(
                        "SELECT checkpoint,cut_mid FROM runner_tag_anchor WHERE session_id=?1",
                        [self.session_ref],
                        |row| Ok((row.get::<_, u64>(0)?, row.get::<_, Option<String>>(1)?)),
                    )
                    .optional()?
                    .unwrap_or_default()
            } else {
                (0, None)
            };
            // Descriptor records already freeze the tag classifier's result. Reading
            // them avoids reparsing every old body at each model step. A call key sits
            // only on a tool result the runner delivered itself, whose body the runner
            // keeps (the harness never stores it).
            let mut query = self.tx.prepare("SELECT e.mid,j.value,p.native_id,json_extract(e.raw,'$.info.thalamus_delivery.call_key') FROM harness_runner_entry e JOIN harness_runner_entry_media m USING(session_ref,lineage,ordinal),json_each(m.parts) j LEFT JOIN harness_runner_entry_part p ON p.session_ref=e.session_ref AND p.lineage=e.lineage AND p.mid=e.mid AND p.wire_part=json_extract(j.value,'$.part') WHERE e.session_ref=?1 AND e.lineage=?2 AND e.ordinal <= (SELECT ordinal FROM harness_runner_message_index WHERE session_ref=?1 AND mid=?3) ORDER BY e.ordinal,CAST(j.key AS INTEGER)")?;
            let mut parts = Vec::new();
            let mut carriers = std::collections::BTreeMap::new();
            for row in
                query.query_map(params![self.session_ref, session.lineage, through], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        decode::<super::super::media::StoredPart>(&row.get::<_, String>(1)?)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<String>>(3)?,
                    ))
                })?
            {
                let (mid, part, native_id, carrier) = row?;
                let kind = part
                    .tag_kind
                    .as_deref()
                    .map(|kind| serde_json::from_value(Value::String(kind.into())))
                    .transpose()
                    .map_err(|_| rusqlite::Error::InvalidQuery)?
                    .unwrap_or(cortexkit_role_llm_runner::tags::PartKind::EmptyText);
                let rendered_at = carrier
                    .as_ref()
                    .and_then(|key| carriers.get(key))
                    .copied()
                    .unwrap_or(parts.len() as u64);
                if let Some(id) = native_id {
                    carriers.insert(id, rendered_at);
                }
                parts.push(Counted {
                    id: PartRef::new(mid, part.part),
                    digest: part.digest,
                    kind,
                    rendered_at,
                });
            }
            let numbering = Numbering::compute(
                Basis::new(
                    self.session_ref,
                    &session.lineage,
                    AnchorSource::Stored { checkpoint, cut },
                ),
                &parts,
            )
            .map_err(|_| rusqlite::Error::InvalidQuery)?;
            for part in parts {
                if let Some(number) = numbering.number_of(&part.id.mid, &part.id.part) {
                    request.numbers.insert(number, (part.id.mid, part.id.part));
                }
            }
        }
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
