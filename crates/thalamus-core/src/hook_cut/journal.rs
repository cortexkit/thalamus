use rusqlite::OptionalExtension;

use super::*;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CutRecord {
    pub request_id: String,
    pub snapshot_digest: String,
    pub reply: ReplacementReply,
    pub wire: String,
    pub head: String,
    pub head_ref: ViewRef,
    pub range: contract::Range,
    pub compaction_id: String,
    pub kept: Vec<SourceMessage>,
    pub applied: bool,
}

#[derive(Debug, Clone)]
pub struct InstalledView {
    pub view: ViewRef,
    /// Exact bytes frozen by MC before issue. Send these unchanged, since the host
    /// only installs a plain-text prefix and cannot reproduce this range view.
    pub view_bytes: String,
    pub range: contract::Range,
    pub compaction_id: String,
    pub kept: Vec<SourceMessage>,
    /// How many leading request messages are the installed synthetic head, so the
    /// caller can separate them from source messages without matching text.
    pub prefix_len: usize,
}

pub struct CutJournal {
    store: Arc<SqliteStore>,
}

impl CutJournal {
    /// Carry only the proof of a native host prefix into a recovery lineage.
    /// Model-view state is not restored. The covered prefix and every witnessed
    /// kept source must still have the same MID and immutable message bytes.
    pub fn copy_native_witness(
        &self,
        from: &LineageActor<'_>,
        to: &LineageActor<'_>,
    ) -> Result<(), String> {
        if from.scope().project != to.scope().project
            || from.scope().conversation_key != to.scope().conversation_key
        {
            return Err("native recovery scope mismatch".into());
        }
        let Some(mut record) = self.load(from)? else {
            return Ok(());
        };
        let old = from.sources().map_err(|e| e.to_string())?;
        let new = to.sources().map_err(|e| e.to_string())?;
        let required = record
            .kept
            .last()
            .and_then(|s| s.ordinal.checked_add(1))
            .unwrap_or(record.range.to)
            .max(record.range.to);
        let required = usize::try_from(required).map_err(|_| "native recovery range overflow")?;
        if record.range.from != 0
            || old.len() < required
            || new.len() < required
            || old[..required]
                .iter()
                .zip(&new)
                .any(|(a, b)| a.mid != b.mid || a.ordinal != b.ordinal || a.ingest != b.ingest)
        {
            return Err("native recovery source mismatch".into());
        }
        for kept in &mut record.kept {
            *kept = new
                .get(kept.ordinal as usize)
                .filter(|s| s.mid == kept.mid)
                .ok_or("native recovery kept source missing")?
                .clone();
        }
        contract::check_bytes(&record.reply.view, record.wire.as_bytes())?;
        contract::check_bytes(&record.head_ref, record.head.as_bytes())?;
        self.save(to, &record)
    }
    pub fn from_shared(store: Arc<SqliteStore>) -> Result<Self, String> {
        let outcome = store
            .migrate(NAMESPACE, MIGRATIONS)
            .map_err(|e| e.to_string())?;
        if outcome.store_ahead() {
            return Err("hook cut schema ahead of binary".into());
        }
        Ok(Self { store })
    }

    pub fn load(&self, actor: &LineageActor<'_>) -> Result<Option<CutRecord>, String> {
        self.store
            .with_conn_fenced(|conn| {
                let json: Option<String> = conn
                    .query_row(
                        "SELECT record_json FROM cc_hook_cut_step WHERE lineage_id=?1",
                        [actor.lineage_id()],
                        |row| row.get(0),
                    )
                    .optional()?;
                json.map(|j| serde_json::from_str(&j).map_err(json_error))
                    .transpose()
            })
            .map_err(|e| e.to_string())
    }

    pub(super) fn issue(&self, actor: &LineageActor<'_>, record: CutRecord) -> Result<(), String> {
        self.save(actor, &record)
    }

    fn save(&self, actor: &LineageActor<'_>, record: &CutRecord) -> Result<(), String> {
        self.store
            .with_conn_fenced(|conn| {
                let json = serde_json::to_string(record).map_err(json_error)?;
                conn.execute(
                    "INSERT INTO cc_hook_cut_step (lineage_id, record_json) VALUES (?1, ?2)
                ON CONFLICT(lineage_id) DO UPDATE SET record_json=excluded.record_json",
                    rusqlite::params![actor.lineage_id(), json],
                )?;
                Ok(())
            })
            .map_err(|e| e.to_string())
    }

    /// Run under the same actor before admitting new source messages, so the synthetic
    /// head is never mistaken for original ingest. Receiving a hook reply does not
    /// set `applied`: `observed` must contain the reply's messages followed by the
    /// exact `kept` source bytes. Messages appended afterward are outside that proof.
    /// Return the authoritative source snapshot with any recovered view so the wire
    /// turn can admit and page messages without reading the full ledger again.
    pub fn recover(
        &self,
        actor: &LineageActor<'_>,
        observed: &[Vec<u8>],
    ) -> Result<(Option<InstalledView>, Vec<SourceMessage>), String> {
        self.recover_inner(actor, observed, true)
    }
    pub fn recognize(
        &self,
        actor: &LineageActor<'_>,
        observed: &[Vec<u8>],
    ) -> Result<(Option<InstalledView>, Vec<SourceMessage>), String> {
        self.recover_inner(actor, observed, false)
    }
    fn recover_inner(
        &self,
        actor: &LineageActor<'_>,
        observed: &[Vec<u8>],
        record_observation: bool,
    ) -> Result<(Option<InstalledView>, Vec<SourceMessage>), String> {
        let record = self.load(actor)?;
        let sources = actor.sources().map_err(|e| format!("source ledger: {e}"))?;
        let Some(mut record) = record else {
            return Ok((None, sources));
        };
        let prefix_len = record.reply.messages.len();
        let expected_len = prefix_len + record.kept.len();
        if observed.len() < expected_len {
            return Ok((None, sources));
        }
        let host_prefix = format!(
            "[{}]",
            observed[..prefix_len]
                .iter()
                .map(|bytes| {
                    std::str::from_utf8(bytes)
                        .map(str::to_string)
                        .map_err(|e| e.to_string())
                })
                .collect::<Result<Vec<_>, _>>()?
                .join(",")
        );
        if host_text(&host_prefix).ok().as_ref() != Some(&record.reply.messages)
            || !record
                .kept
                .iter()
                .zip(&observed[prefix_len..expected_len])
                .all(|(m, bytes)| crate::mid::cc_step_state::same_source(&m.ingest, bytes))
        {
            return Ok((None, sources));
        }
        contract::check_bytes(&record.reply.view, record.wire.as_bytes())?;
        contract::check_bytes(&record.head_ref, record.head.as_bytes())?;
        let by_mid: std::collections::HashMap<_, _> =
            sources.iter().map(|source| (&source.mid, source)).collect();
        if !record
            .kept
            .iter()
            .all(|message| by_mid.get(&message.mid).copied() == Some(message))
        {
            return Err("retained source ledger mismatch".into());
        }
        if !record.applied && record_observation {
            record.applied = true;
            self.save(actor, &record)?;
        }
        Ok((
            Some(InstalledView {
                prefix_len,
                view: record.reply.view,
                view_bytes: record.wire,
                range: record.range,
                compaction_id: record.compaction_id,
                kept: record.kept,
            }),
            sources,
        ))
    }
}

fn json_error(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}
