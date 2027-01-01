//! Transcript writers for appends and lineage replacements. A replacement can write a
//! snapshot of the kept history. Run and entry indexes in `projections` let readers
//! look up individual records and summaries without loading that snapshot.
use super::{entries::*, params, OptionalExtension, Tx};
use crate::runner::{RunRecord, SessionRecord};
use crate::sqlite_integer::{read_u64, sql_i64};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub fn digest(value: &Value) -> String {
    digest_and_len(value).0
}

/// [`digest`] and the length of the JSON it is taken over.
pub fn digest_and_len(value: &Value) -> (String, usize) {
    let text = value.to_string();
    (format!("{:x}", Sha256::digest(text.as_bytes())), text.len())
}

/// One entry for [`Tx::append_transcript`] or [`Tx::put_transcript`] to store.
#[derive(Clone, Copy)]
pub struct NewEntry<'a> {
    pub raw: &'a str,
    pub written_at: u64,
    pub run_id: Option<&'a str>,
    /// How a send was delivered as this message: an encoded `EntryDelivery`.
    pub delivered_as: Option<&'a str>,
    /// Whether the run that wrote this message rendered tags.
    pub tag_rendered: bool,
}

pub(crate) struct FullSnapshot {
    pub cut: Option<super::window::WindowCut>,
    pub history: Vec<String>,
    /// The id each `history` body is stored under, position for position, for a session
    /// whose bodies name no id of their own (`EntryCodec::ids_from_index`). Empty for
    /// every other session, whose ids come from the bodies.
    pub mids: Vec<String>,
    pub written_at: Vec<u64>,
    pub entries: Vec<Entry>,
    pub lineage: String,
}

/// The newest entry of run `?3`. Without the hint, SQLite walks back from the chat's newest
/// entry until it meets the run, which reads a long chat once for each of its old runs.
pub(super) const LAST_RUN_ORDINAL: &str =
    "SELECT ordinal FROM harness_runner_entry INDEXED BY harness_runner_entry_run
     WHERE session_ref=?1 AND lineage=?2 AND run_id=?3 ORDER BY ordinal DESC LIMIT 1";

/// The oldest entry of run `?3`.
const FIRST_RUN_ORDINAL: &str =
    "SELECT ordinal FROM harness_runner_entry INDEXED BY harness_runner_entry_run
     WHERE session_ref=?1 AND lineage=?2 AND run_id=?3 ORDER BY ordinal LIMIT 1";

/// [`LAST_RUN_ORDINAL`], passing over the messages named in the JSON list `?4`.
pub(super) const LAST_VISIBLE_RUN_ORDINAL: &str =
    "SELECT ordinal FROM harness_runner_entry INDEXED BY harness_runner_entry_run
     WHERE session_ref=?1 AND lineage=?2 AND run_id=?3
       AND mid NOT IN (SELECT value FROM json_each(?4)) ORDER BY ordinal DESC LIMIT 1";

impl Tx<'_> {
    /// The number of the first message of run `run`, if it has one yet.
    pub(crate) fn first_of_run(&self, lineage: &str, run: &str) -> rusqlite::Result<Option<u64>> {
        self.tx
            .prepare_cached(FIRST_RUN_ORDINAL)?
            .query_row(params![self.session_ref, lineage, run], |row| {
                read_u64(row, 0)
            })
            .optional()
    }

    pub(crate) fn native_part_position(
        &self,
        lineage: &str,
        mid: &str,
        id: &str,
    ) -> rusqlite::Result<Option<u32>> {
        self.tx.query_row("SELECT native_position FROM harness_runner_entry_part WHERE session_ref=?1 AND lineage=?2 AND mid=?3 AND native_id=?4",params![self.session_ref,lineage,mid,id],|row|row.get(0)).optional()
    }

    pub(crate) fn last_run_ordinal(
        &self,
        lineage: &str,
        run: &str,
    ) -> rusqlite::Result<Option<u64>> {
        self.tx
            .prepare_cached(LAST_RUN_ORDINAL)?
            .query_row(params![self.session_ref, lineage, run], |r| read_u64(r, 0))
            .optional()
    }

    pub(crate) fn last_visible_run_ordinal(
        &self,
        lineage: &str,
        run: &str,
        excluded: &std::collections::BTreeSet<String>,
    ) -> rusqlite::Result<Option<u64>> {
        if excluded.is_empty() {
            return self.last_run_ordinal(lineage, run);
        }
        let excluded = json!(excluded).to_string();
        self.tx
            .prepare_cached(LAST_VISIBLE_RUN_ORDINAL)?
            .query_row(params![self.session_ref, lineage, run, excluded], |r| {
                read_u64(r, 0)
            })
            .optional()
    }

    /// An append writes only the new entries. A replacement moves the session to a new
    /// lineage and keeps the old lineage's rows until the move is recorded as complete:
    /// the kept prefix's tags carry over and the old rows are then reclaimed. The move is
    /// a durable row, so a restart finishes it.
    ///
    /// `deliveries` maps message ids to how a send was delivered as that message, for
    /// every send of the session. When given it is authoritative: existing entries whose
    /// stored delivery differs are updated. Without it, a re-ingested entry keeps the
    /// delivery it had in the old lineage.
    pub(crate) fn put_transcript(
        &self,
        session: &SessionRecord,
        snapshot: &FullSnapshot,
        attribution: &[Option<String>],
        runs: &[RunRecord],
        deliveries: Option<&BTreeMap<String, String>>,
    ) -> rusqlite::Result<()> {
        let replacement = snapshot.lineage != session.lineage;
        if replacement {
            self.create_lineage(&session.lineage)?;
            if let Some(cut) = &snapshot.cut {
                self.set_window_cut(&session.lineage, Some(cut))?;
            }
            self.tx.execute("UPDATE harness_runner_landing_intent SET record=json_set(record,'$.lineage',?3) WHERE session_ref=?1 AND json_extract(record,'$.lineage')=?2", params![self.session_ref,snapshot.lineage,session.lineage])?;
        }
        let start = if replacement {
            0
        } else {
            self.window_len(&session.lineage)? as usize
        };
        if start > snapshot.history.len() {
            return Err(refusal(EntryError::Invalid(
                "the history to store is shorter than the line it extends",
            )));
        }
        let run_bits: BTreeMap<_, _> = runs
            .iter()
            .map(|r| (r.run_id.as_str(), r.tag_rendered))
            .collect();
        let prior_entries: BTreeMap<_, _> = snapshot
            .entries
            .iter()
            .map(|entry| (entry.mid.as_str(), entry))
            .collect();
        let codec = super::entry_codec::for_session(session)?;
        for (position, raw) in snapshot.history.iter().enumerate().skip(start) {
            let value = stored_entry(raw, codec.ids_from_index()).map_err(|problem| {
                rusqlite::Error::InvalidParameterName(format!(
                    "unreadable entry at {position}: {problem}"
                ))
            })?;
            let decoded = if codec.ids_from_index() {
                let mid = snapshot.mids.get(position).ok_or_else(|| {
                    refusal(EntryError::IdUnreadable {
                        position,
                        reason: "its body names no id, and the history gives none for it",
                    })
                })?;
                super::entry_codec::decode_with_id(codec, &value, mid)
            } else {
                codec.decode(&value)
            };
            let mid = decoded.mid.filter(|mid| !mid.is_empty()).ok_or_else(|| {
                refusal(EntryError::IdUnreadable {
                    position,
                    reason: "the host's entry codec reads no id from it",
                })
            })?;
            let run_id = attribution.get(position).and_then(Option::as_deref);
            let prior = prior_entries.get(mid).copied();
            let catalog = self.entry_catalog(&session.lineage)?;
            let assigned = self.message_assignment(mid)?;
            let ordinal = assigned.as_ref().map_or(catalog.end, |a| a.ordinal);
            if ordinal < catalog.end {
                // A message numbered earlier sits after messages appended in this pass: the
                // host's order put history the runner had not numbered ahead of it.
                tracing::warn!(target: "runner", mid, ordinal, entry_count = catalog.end,
                    host_count = catalog.host_count, position,
                    "a resync met a message numbered before entries it just appended");
            }
            if catalog.end != ordinal {
                self.tx.execute("UPDATE harness_runner_lineage SET entry_count=?3,projection_through=?3 WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,session.lineage,sql_i64(ordinal)?])?;
            }
            if self.window_len(&session.lineage)? == 0
                && self.window_cut(&session.lineage)?.is_none()
            {
                self.tx.execute("UPDATE harness_runner_window SET first_ordinal=?3 WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,session.lineage,sql_i64(ordinal)?])?;
            }
            let tag_rendered = prior.map(|e| e.tag_rendered).unwrap_or_else(|| {
                run_id
                    .and_then(|id| run_bits.get(id).copied())
                    .unwrap_or(false)
            });
            let delivered_as = match deliveries {
                Some(deliveries) => deliveries.get(mid).cloned(),
                None => prior
                    .and_then(|e| e.delivered_as.clone())
                    .or_else(|| decoded.delivered_as.clone()),
            };
            self.insert_entry(
                session,
                &decoded,
                NewEntry {
                    raw,
                    written_at: assigned
                        .as_ref()
                        .filter(|_| prior.is_none())
                        .map(|entry| entry.written_at)
                        .unwrap_or_else(|| {
                            snapshot
                                .written_at
                                .get(position)
                                .copied()
                                .unwrap_or(session.last_activity)
                        }),
                    run_id,
                    delivered_as: delivered_as.as_deref(),
                    tag_rendered,
                },
            )?;
        }
        if replacement {
            if let Some(mut cut) = self.window_cut(&session.lineage)? {
                let end = self.entry_catalog(&session.lineage)?.end;
                cut.first_mid = self
                    .host_entry_in(
                        &session.lineage,
                        cut.first_ordinal,
                        end.saturating_sub(1),
                        true,
                    )?
                    .unwrap_or_default();
                self.set_window_cut(&session.lineage, Some(&cut))?;
            }
            let prefix = snapshot
                .entries
                .iter()
                .zip(&snapshot.history)
                .take_while(|(a, b)| {
                    serde_json::from_str::<Value>(&a.raw).ok()
                        == serde_json::from_str::<Value>(b).ok()
                })
                .count();
            self.tx.execute("INSERT INTO harness_runner_transition(session_ref,old_lineage,new_lineage,prefix_count) VALUES (?1,?2,?3,?4)", params![self.session_ref,snapshot.lineage,session.lineage,sql_i64(prefix)?])?;
        }
        // An older entry can change run when a delivery receipt arrives after it was
        // stored. Only the runs that gained or lost an entry get their summaries rebuilt.
        let mut moved: std::collections::BTreeSet<String> = Default::default();
        for (position, run) in attribution.iter().enumerate() {
            let Some(stored) = snapshot
                .entries
                .get(position)
                .filter(|entry| entry.run_id != *run)
            else {
                continue;
            };
            let changed = self.tx.execute("UPDATE harness_runner_entry SET run_id=?4 WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3 AND run_id IS NOT ?4", params![self.session_ref,session.lineage,sql_i64(stored.ordinal)?,run])?;
            if changed > 0 {
                moved.extend(stored.run_id.iter().chain(run.iter()).cloned());
            }
        }
        if let (Some(deliveries), false) = (deliveries, replacement) {
            for entry in &snapshot.entries {
                let wanted = deliveries.get(&entry.mid);
                if entry.delivered_as.as_ref() != wanted {
                    self.tx.execute("UPDATE harness_runner_entry SET delivered_as=?4 WHERE session_ref=?1 AND lineage=?2 AND mid=?3", params![self.session_ref,session.lineage,entry.mid,wanted])?;
                }
            }
        }
        self.reproject_runs(&session.lineage, moved.iter().map(String::as_str))?;
        self.tx.execute("UPDATE harness_runner_lineage SET latest_attributed_run=(SELECT run_id FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND run_id IS NOT NULL ORDER BY ordinal DESC LIMIT 1) WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,session.lineage])?;
        Ok(())
    }

    /// Append entries after the lineage's existing entries, without loading those
    /// entries. Returns the first new entry's ordinal.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn append_transcript(
        &self,
        session: &SessionRecord,
        entries: &[NewEntry<'_>],
    ) -> rusqlite::Result<u64> {
        let start = self.entry_catalog(&session.lineage)?.end;
        let inputs: Vec<_> = entries
            .iter()
            .map(|entry| super::window::WindowInput {
                entry: *entry,
                tags: &[],
            })
            .collect();
        self.ingest_window(session, &inputs, None)?;
        Ok(start)
    }

    /// Whether the history already holds the answer of completed `run`, so
    /// [`Self::record_final_assistant`] has nothing to add. It spares reading the session's
    /// record, hundreds of kilobytes on a main session, for each run that ends.
    pub(super) fn names_final_assistant(&self, run: &RunRecord) -> rusqlite::Result<bool> {
        Ok(self
            .run_facts(&run.lineage, &run.run_id)?
            .is_some_and(|facts| facts.final_assistant.is_some()))
    }

    /// Record the last step's empty answer when a host completed a turn without storing
    /// an assistant row. This entry exists only in the runner index: native transcript
    /// reads drive model rendering and compaction, so it adds no model-visible part, tag
    /// number, notice, or cursor for compaction's newest entry. Its empty content is what `run.result` names.
    pub(super) fn record_final_assistant(
        &self,
        session: &SessionRecord,
        run: &RunRecord,
    ) -> rusqlite::Result<()> {
        let facts = self.run_facts(&run.lineage, &run.run_id)?;
        // A terminal record can precede intake during recovery. But a Claude Code run
        // that was already observed starting can finish after the host drops a reply
        // with no visible output and merges the prompt into an unattributed host row.
        // Its completed result still needs an assistant, not a reference to that user row.
        let observed_start =
            session.harness == crate::runner::host::CLAUDE_CODE && run.started_at.is_some();
        if facts
            .as_ref()
            .is_some_and(|facts| facts.final_assistant.is_some())
            || (!observed_start
                && !facts.is_some_and(|facts| facts.start.is_some() || facts.last_entry.is_some()))
        {
            return Ok(());
        }
        // If a real reply is attributed after this write, the newer reply becomes the
        // answer. The empty entry stays readable before it but is never a model step.
        let digest = Sha256::digest(run.run_id.as_bytes());
        let hex: String = digest[..12]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let mid = format!("thalamus-final-{hex}");
        let at = run
            .ended_at
            .or(run.started_at)
            .unwrap_or(session.last_activity)
            .max(1);
        let marker = crate::runner::request_rides::RUNNER_ENTRY_KEY;
        let value = match session.harness.as_str() {
            crate::runner::host::OPENCODE2 => json!({
                "id":mid,"type":"assistant","time":{"created":at,"completed":at},
                "finish":"stop","content":[],"metadata":{marker:true}
            }),
            crate::runner::host::PI => json!({
                "type":"message","id":mid,"parentId":null,
                "timestamp":super::entry_codec::pi::timestamp(at),
                "message":{"role":"assistant","content":[],"stopReason":"stop","timestamp":at},
                marker:true
            }),
            crate::runner::host::CLAUDE_CODE => json!({
                "role":"assistant","content":[],marker:true
            }),
            _ => return Err(rusqlite::Error::InvalidQuery),
        };
        let raw = value.to_string();
        let codec = super::entry_codec::for_session(session)?;
        let decoded = super::entry_codec::decode_with_id(codec, &value, &mid);
        self.insert_entry(
            session,
            &decoded,
            NewEntry {
                raw: &raw,
                written_at: at,
                run_id: Some(&run.run_id),
                delivered_as: None,
                tag_rendered: run.tag_rendered,
            },
        )
    }

    /// Store one entry at the lineage's next ordinal with its part identities.
    pub(super) fn insert_entry(
        &self,
        session: &SessionRecord,
        decoded: &super::entry_codec::DecodedEntry<'_>,
        new: NewEntry<'_>,
    ) -> rusqlite::Result<()> {
        let NewEntry {
            raw,
            written_at,
            run_id,
            delivered_as,
            tag_rendered,
        } = new;
        let mid = decoded.mid.ok_or_else(|| {
            refusal(EntryError::Invalid(
                "the host's entry codec read no id from the entry",
            ))
        })?;
        self.append_decoded_entries(
            &session.lineage,
            &[EntryInput {
                mid,
                raw,
                written_at,
                role: decoded.role.ok_or_else(|| {
                    refusal(EntryError::Invalid(
                        "the host's entry codec read no role from the entry",
                    ))
                })?,
                parent_mid: decoded.parent_mid,
                origin: decoded.origin,
                host_semantic_digest: &decoded.semantic_digest,
                entry_digest: &decoded.content_digest,
                run_id,
                delivered_as,
                anchor_mid: None,
                tag_rendered,
            }],
            &[decoded],
            SourceCheckpoint::default(),
        )?;
        for part in decoded.native_parts.as_ref().ok_or_else(|| {
            refusal(EntryError::Invalid(
                "the host's entry codec read no parts from the entry",
            ))
        })? {
            if part.id.is_empty() {
                continue;
            }
            let native_position = part.wire as u32;
            self.tx.prepare_cached("INSERT INTO harness_runner_entry_part(session_ref,lineage,mid,wire_part,native_id,native_position,content_digest) VALUES (?1,?2,?3,?4,?5,?6,?7)")?.execute(params![self.session_ref,session.lineage,mid,sql_i64(part.wire)?,part.id,native_position,part.digest])?;
        }
        Ok(())
    }

    /// Copies a lineage's rows to a new lineage inside SQLite, so moving a session to a new
    /// lineage without changing its stored entries never loads a transcript body into memory.
    pub(crate) fn copy_lineage(&self, old: &str, new: &str) -> rusqlite::Result<()> {
        self.tx.execute("INSERT INTO harness_runner_lineage SELECT session_ref,?3,entry_count,host_count,last_mid,last_assistant_ordinal,latest_attributed_run,source_epoch,source_revision,source_cursor,tagged_through,projection_through FROM harness_runner_lineage WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,old,new])?;
        self.tx.execute("INSERT INTO harness_runner_entry (session_ref,lineage,ordinal,mid,written_at,role,parent_mid,origin,host_semantic_digest,entry_digest,run_id,delivered_as,anchor_mid,tag_rendered,raw_bytes,raw) SELECT session_ref,?3,ordinal,mid,written_at,role,parent_mid,origin,host_semantic_digest,entry_digest,run_id,delivered_as,anchor_mid,tag_rendered,raw_bytes,raw FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,old,new])?;
        self.tx.execute("INSERT INTO harness_runner_entry_media (session_ref,lineage,ordinal,digest,parts,payloads) SELECT session_ref,?3,ordinal,digest,parts,payloads FROM harness_runner_entry_media WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,old,new])?;
        self.tx.execute("INSERT INTO harness_runner_media SELECT session_ref,?3,sha256,mid,path,mime,size FROM harness_runner_media WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,old,new])?;
        self.tx.execute("INSERT INTO harness_runner_entry_part SELECT session_ref,?3,mid,wire_part,native_id,native_position,content_digest FROM harness_runner_entry_part WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,old,new])?;
        self.tx.execute("INSERT INTO harness_runner_run_summary SELECT session_ref,?3,run_id,state,start_ordinal,last_entry_ordinal,final_assistant_ordinal,final_finish,completed_steps,usage,projection_through FROM harness_runner_run_summary WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,old,new])?;
        self.rename_dropped_line(old, new)?;
        self.tx.execute("INSERT INTO harness_runner_window SELECT session_ref,?3,first_ordinal,seed_required,cut,row_count FROM harness_runner_window WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,old,new])?;
        self.tx.execute("INSERT INTO harness_runner_window_tag SELECT session_ref,?3,mid,part_id,n FROM harness_runner_window_tag WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,old,new])?;
        Ok(())
    }

    pub(crate) fn retarget_lineage(&self, old: &str, new: &str) -> rusqlite::Result<()> {
        for table in ["harness_runner_landing_intent", "harness_runner_send"] {
            self.tx.execute(&format!("UPDATE {table} SET record=json_set(record,'$.lineage',?3) WHERE session_ref=?1 AND json_extract(record,'$.lineage')=?2"), params![self.session_ref,old,new])?;
        }
        self.tx.execute("UPDATE harness_runner_run SET record=json_set(record,'$.lineage',?3),summary=json_set(summary,'$.lineage',?3) WHERE session_ref=?1 AND json_extract(summary,'$.lineage')=?2", params![self.session_ref,old,new])?;
        Ok(())
    }
}

/// A stored host message as JSON. A body that names no id of its own (`ids_from_index`: a
/// Messages API message, whose id is the index's) needs its role and content; any other
/// body's id is read by its session's entry codec, which refuses a body it finds none in.
pub(crate) fn stored_entry(text: &str, ids_from_index: bool) -> Result<Value, &'static str> {
    let message: Value = serde_json::from_str(text).map_err(|_| "not_json")?;
    if ids_from_index {
        if !message["role"].is_string() {
            return Err("role_missing");
        }
        if !(message["content"].is_string() || message["content"].is_array()) {
            return Err("content_missing");
        }
    }
    Ok(message)
}
