//! Explicit compatibility snapshots for consumers that have not become incremental,
//! and the transcript writers. Metadata loads never call these adapters. Observation,
//! compaction and crash-cut recovery still need full snapshots until their incremental
//! readers replace them; status, result, pages and tool-result landing read the run
//! summaries and indexes in `projections` instead.
#[cfg(test)]
use super::{decode, encode};
use super::{entries::*, params, OptionalExtension, Tx};
use crate::runner::{RunRecord, SessionRecord};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub(crate) fn digest(value: &Value) -> String {
    format!("{:x}", Sha256::digest(value.to_string().as_bytes()))
}

/// One entry for [`Tx::append_transcript`] or [`Tx::put_transcript`] to store.
#[derive(Clone, Copy)]
pub(crate) struct NewEntry<'a> {
    pub raw: &'a str,
    pub written_at: u64,
    pub run_id: Option<&'a str>,
    /// How a send was delivered as this message: an encoded `EntryDelivery`.
    pub delivered_as: Option<&'a str>,
    /// Whether the run that wrote this message rendered tags.
    pub tag_rendered: bool,
}

pub(crate) struct FullSnapshot {
    pub seed: Option<Value>,
    pub cut: Option<super::window::WindowCut>,
    pub history: Vec<String>,
    pub written_at: Vec<u64>,
    pub entries: Vec<Entry>,
    pub lineage: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct CrashEdit {
    pub mid: String,
    pub part_key: String,
    pub content_digest: Option<String>,
    pub native_position: Option<u32>,
}

impl Tx<'_> {
    pub(crate) fn expose_landing_tag(
        &self,
        tags: &thalamus_runner_core::TagStore,
        number: u64,
    ) -> rusqlite::Result<()> {
        tags.expose_in(self.tx, self.session_ref, number)?
            .map(|_| ())
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
    }

    pub(crate) fn native_part_position(
        &self,
        lineage: &str,
        mid: &str,
        id: &str,
    ) -> rusqlite::Result<Option<u32>> {
        self.tx.query_row("SELECT native_position FROM harness_runner_entry_part WHERE session_ref=?1 AND lineage=?2 AND mid=?3 AND native_id=?4",params![self.session_ref,lineage,mid,id],|row|row.get(0)).optional()
    }

    pub(crate) fn refresh_crash_positions(
        &self,
        rows: &[Box<serde_json::value::RawValue>],
    ) -> rusqlite::Result<()> {
        for raw in rows {
            let value: Value = serde_json::from_str(raw.get())
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            let Some(mid) = value["info"]["id"].as_str() else {
                continue;
            };
            for (at, part) in value["parts"].as_array().into_iter().flatten().enumerate() {
                if let Some(id) = part["id"].as_str() {
                    self.tx.execute("UPDATE harness_runner_crash_edit SET native_position=CASE WHEN content_digest IS NULL OR content_digest=?5 THEN ?4 ELSE NULL END WHERE session_ref=?1 AND native_mid=?2 AND part_key=?3", params![self.session_ref,mid,id,at,digest(part)])?;
                }
            }
        }
        Ok(())
    }
    pub(crate) fn last_run_ordinal(
        &self,
        lineage: &str,
        run: &str,
    ) -> rusqlite::Result<Option<u64>> {
        self.tx.query_row("SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND run_id=?3 ORDER BY ordinal DESC LIMIT 1", params![self.session_ref,lineage,run], |r| r.get(0)).optional()
    }
    #[cfg(test)]
    pub(crate) fn temporary_full_snapshot(&self, lineage: &str) -> rusqlite::Result<FullSnapshot> {
        let page = self.full_entry_snapshot(lineage)?;
        Ok(FullSnapshot {
            cut: self.window_cut(lineage)?,
            seed: self
                .window_first(lineage)?
                .checked_sub(1)
                .map(|ordinal| self.export_window_fold_seed(lineage, ordinal))
                .transpose()?
                .flatten(),
            history: page.entries.iter().map(|e| e.raw.clone()).collect(),
            written_at: page.entries.iter().map(|e| e.written_at).collect(),
            entries: page.entries,
            lineage: lineage.into(),
        })
    }

    pub(crate) fn crash_edits(&self) -> rusqlite::Result<Vec<CrashEdit>> {
        let mut query = self.tx.prepare("SELECT native_mid,part_key,content_digest,native_position FROM harness_runner_crash_edit WHERE session_ref=?1 ORDER BY native_mid,part_key")?;
        let result = query
            .query_map([self.session_ref], |r| {
                Ok(CrashEdit {
                    mid: r.get(0)?,
                    part_key: r.get(1)?,
                    content_digest: r.get(2)?,
                    native_position: r.get(3)?,
                })
            })?
            .collect();
        result
    }

    pub(crate) fn put_crash_edits(
        &self,
        transition: &str,
        edits: &[CrashEdit],
    ) -> rusqlite::Result<()> {
        for edit in edits {
            self.tx.execute("INSERT INTO harness_runner_crash_edit(session_ref,native_mid,part_key,transition_id,content_digest,native_position) VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(session_ref,native_mid,part_key) DO UPDATE SET transition_id=excluded.transition_id,content_digest=excluded.content_digest,native_position=excluded.native_position",
                params![self.session_ref, edit.mid, edit.part_key, transition, edit.content_digest, edit.native_position])?;
        }
        Ok(())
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
            if let Some(seed) = &snapshot.seed {
                self.put_window_fold_seed(&session.lineage, seed)?;
            }
            self.tx.execute("UPDATE harness_runner_landing_intent SET record=json_set(record,'$.lineage',?3) WHERE session_ref=?1 AND json_extract(record,'$.lineage')=?2", params![self.session_ref,snapshot.lineage,session.lineage])?;
        }
        let start = if replacement {
            0
        } else {
            self.window_len(&session.lineage)? as usize
        };
        if start > snapshot.history.len() {
            return Err(rusqlite::Error::InvalidQuery);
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
        let crash_edits = self.crash_edits()?;
        for (position, raw) in snapshot.history.iter().enumerate().skip(start) {
            let value = stored_entry(raw).map_err(|problem| {
                rusqlite::Error::InvalidParameterName(format!(
                    "unreadable entry at {position}: {problem}"
                ))
            })?;
            let decoded = super::entry_codec::for_session(session)?.decode(&value);
            let mid = decoded.mid.ok_or(rusqlite::Error::InvalidQuery)?;
            let run_id = attribution.get(position).and_then(Option::as_deref);
            let prior = prior_entries.get(mid).copied();
            let catalog = self.entry_catalog(&session.lineage)?;
            let assigned = self.message_assignment(mid)?;
            if assigned.is_none() && self.unfinished_native_before(&value)? {
                return Err(rusqlite::Error::InvalidParameterName(
                    "unfinished_native_prefix".into(),
                ));
            }
            let ordinal = assigned.as_ref().map_or(catalog.entry_count, |a| a.ordinal);
            if ordinal < catalog.entry_count {
                // A message numbered earlier sits after messages appended in this pass: the
                // host's order put history the runner had not numbered ahead of it.
                tracing::warn!(target: "runner", mid, ordinal, entry_count = catalog.entry_count,
                    host_count = catalog.host_count, position,
                    "a resync met a message numbered before entries it just appended");
            }
            if catalog.entry_count != ordinal {
                self.tx.execute("UPDATE harness_runner_lineage SET entry_count=?3,projection_through=?3 WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,session.lineage,ordinal])?;
            }
            if self.window_len(&session.lineage)? == 0
                && self.window_cut(&session.lineage)?.is_none()
            {
                self.tx.execute("UPDATE harness_runner_window SET first_ordinal=?3 WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,session.lineage,ordinal])?;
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
                &crash_edits,
            )?;
        }
        if replacement {
            if let Some(mut cut) = self.window_cut(&session.lineage)? {
                let end = self.entry_catalog(&session.lineage)?.entry_count;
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
            super::super::part_identity::replace(
                self.tx,
                self.session_ref,
                snapshot,
                &session.lineage,
            )?;
            self.tx.execute("INSERT INTO harness_runner_transition(session_ref,old_lineage,new_lineage,prefix_count) VALUES (?1,?2,?3,?4)", params![self.session_ref,snapshot.lineage,session.lineage,prefix])?;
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
            let changed = self.tx.execute("UPDATE harness_runner_entry SET run_id=?4 WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3 AND run_id IS NOT ?4", params![self.session_ref,session.lineage,stored.ordinal,run])?;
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

    /// Append entries the runner itself writes after the lineage's existing entries,
    /// without loading those entries. Returns the first new entry's ordinal.
    pub(crate) fn append_transcript(
        &self,
        session: &SessionRecord,
        entries: &[NewEntry<'_>],
    ) -> rusqlite::Result<u64> {
        let start = self.entry_catalog(&session.lineage)?.entry_count;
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

    /// Store one entry at the lineage's next ordinal with its part identities.
    pub(super) fn insert_entry(
        &self,
        session: &SessionRecord,
        decoded: &super::entry_codec::DecodedEntry<'_>,
        new: NewEntry<'_>,
        crash_edits: &[CrashEdit],
    ) -> rusqlite::Result<()> {
        let NewEntry {
            raw,
            written_at,
            run_id,
            delivered_as,
            tag_rendered,
        } = new;
        let mid = decoded.mid.ok_or(rusqlite::Error::InvalidQuery)?;
        self.append_decoded_entries(
            &session.lineage,
            &[EntryInput {
                mid,
                raw,
                written_at,
                role: decoded.role.ok_or(rusqlite::Error::InvalidQuery)?,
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
        for part in decoded
            .native_parts
            .as_ref()
            .ok_or(rusqlite::Error::InvalidQuery)?
        {
            if part.id.is_empty() {
                continue;
            }
            let mut native_position = part.wire as u32;
            {
                let mut removed: Vec<_> = crash_edits
                    .iter()
                    .filter(|e| e.mid == mid)
                    .filter_map(|e| e.native_position)
                    .collect();
                removed.sort_unstable();
                for at in removed {
                    if at <= native_position {
                        native_position += 1;
                    }
                }
            }
            self.tx.execute("INSERT INTO harness_runner_entry_part(session_ref,lineage,mid,wire_part,native_id,native_position,content_digest) VALUES (?1,?2,?3,?4,?5,?6,?7)", params![self.session_ref,session.lineage,mid,part.wire,part.id,native_position,part.digest])?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn pending_transition(&self, lineage: &str) -> rusqlite::Result<Option<String>> {
        self.tx.query_row("SELECT old_lineage FROM harness_runner_transition WHERE session_ref=?1 AND new_lineage=?2 AND completed=0", params![self.session_ref,lineage], |r| r.get(0)).optional()
    }

    pub(crate) fn complete_transition(&self, lineage: &str) -> rusqlite::Result<()> {
        self.tx.execute("UPDATE harness_runner_transition SET completed=1 WHERE session_ref=?1 AND new_lineage=?2", params![self.session_ref,lineage])?;
        // Control events keep only pointers and lifecycle metadata. Subscription
        // replay fences their cursors at the current lineage boundary.
        for table in [
            "harness_runner_entry",
            "harness_runner_entry_media",
            "harness_runner_media",
            "harness_runner_entry_part",
            "harness_runner_lineage",
            "harness_runner_run_summary",
            "harness_runner_entry_fact",
            "harness_runner_window_tag",
        ] {
            self.tx.execute(&format!("DELETE FROM {table} WHERE session_ref=?1 AND lineage IN (SELECT old_lineage FROM harness_runner_transition WHERE session_ref=?1 AND completed=1) AND lineage NOT IN (SELECT old_lineage FROM harness_runner_transition WHERE session_ref=?1 AND completed=0) AND lineage!=?2"), params![self.session_ref,lineage])?;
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
        self.tx.execute("INSERT INTO harness_runner_entry_fact SELECT session_ref,?3,ordinal,mid,parts,chars_through,model_user,marker_user,path_entry,reading,overflow,turn_user,facts FROM harness_runner_entry_fact WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,old,new])?;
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

    pub(crate) fn begin_cut_transition(&self, old: &str, new: &str) -> rusqlite::Result<()> {
        self.tx.execute("INSERT INTO harness_runner_transition(session_ref,old_lineage,new_lineage,prefix_count) VALUES (?1,?2,?3,0)", params![self.session_ref,old,new])?;
        Ok(())
    }

    pub(crate) fn discard_prepared_lineage(&self, lineage: &str) -> rusqlite::Result<()> {
        let active = self
            .session::<Value>()?
            .is_some_and(|session| session["lineage"] == lineage);
        if active {
            return Err(rusqlite::Error::InvalidQuery);
        }
        for table in [
            "harness_runner_entry",
            "harness_runner_entry_media",
            "harness_runner_media",
            "harness_runner_entry_part",
            "harness_runner_lineage",
            "harness_runner_run_summary",
            "harness_runner_entry_fact",
            "harness_runner_window_tag",
            "harness_runner_window",
        ] {
            self.tx.execute(
                &format!("DELETE FROM {table} WHERE session_ref=?1 AND lineage=?2"),
                params![self.session_ref, lineage],
            )?;
        }
        Ok(())
    }

    pub(crate) fn cut_part_state(&self, old: &str, new: &str) -> rusqlite::Result<()> {
        self.tx.execute("DELETE FROM runner_compaction_strip WHERE session=?1 AND NOT EXISTS(SELECT 1 FROM harness_runner_entry e WHERE e.session_ref=?1 AND e.lineage=?2 AND e.mid=runner_compaction_strip.mid)",params![self.session_ref,new])?;
        self.tx.execute("INSERT INTO runner_compaction_part_map VALUES (?1,?2,?3,'[]') ON CONFLICT(session) DO UPDATE SET old_lineage=excluded.old_lineage,lineage=excluded.lineage,mapping=excluded.mapping",params![self.session_ref,old,new])?;
        Ok(())
    }

    pub(crate) fn copy_lineage_tail(&self, old: &str, new: &str) -> rusqlite::Result<()> {
        let from = self.entry_catalog(new)?.entry_count;
        let end = self.entry_catalog(old)?.entry_count;
        if from == end {
            return Ok(());
        }
        self.tx.execute("INSERT INTO harness_runner_entry (session_ref,lineage,ordinal,mid,written_at,role,parent_mid,origin,host_semantic_digest,entry_digest,run_id,delivered_as,anchor_mid,tag_rendered,raw_bytes,raw) SELECT session_ref,?3,ordinal,mid,written_at,role,parent_mid,origin,host_semantic_digest,entry_digest,run_id,delivered_as,anchor_mid,tag_rendered,raw_bytes,raw FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?4", params![self.session_ref,old,new,from])?;
        self.tx.execute("INSERT INTO harness_runner_entry_media (session_ref,lineage,ordinal,digest,parts,payloads) SELECT session_ref,?3,ordinal,digest,parts,payloads FROM harness_runner_entry_media WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?4", params![self.session_ref,old,new,from])?;
        self.tx.execute("INSERT INTO harness_runner_media SELECT p.session_ref,?3,p.sha256,p.mid,p.path,p.mime,p.size FROM harness_runner_media p JOIN harness_runner_entry e ON e.session_ref=p.session_ref AND e.lineage=p.lineage AND e.mid=p.mid WHERE p.session_ref=?1 AND p.lineage=?2 AND e.ordinal>=?4", params![self.session_ref,old,new,from])?;
        self.tx.execute("INSERT INTO harness_runner_entry_part SELECT p.session_ref,?3,p.mid,p.wire_part,p.native_id,p.native_position,p.content_digest FROM harness_runner_entry_part p JOIN harness_runner_entry e ON e.session_ref=p.session_ref AND e.lineage=p.lineage AND e.mid=p.mid WHERE p.session_ref=?1 AND p.lineage=?2 AND e.ordinal>=?4", params![self.session_ref,old,new,from])?;
        self.tx.execute("INSERT INTO harness_runner_entry_fact SELECT session_ref,?3,ordinal,mid,parts,chars_through,model_user,marker_user,path_entry,reading,overflow,turn_user,facts FROM harness_runner_entry_fact WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?4", params![self.session_ref,old,new,from])?;
        self.tx.execute("INSERT INTO harness_runner_window_tag SELECT p.session_ref,?3,p.mid,p.part_id,p.n FROM harness_runner_window_tag p JOIN harness_runner_entry e ON e.session_ref=p.session_ref AND e.lineage=p.lineage AND e.mid=p.mid WHERE p.session_ref=?1 AND p.lineage=?2 AND e.ordinal>=?4", params![self.session_ref,old,new,from])?;
        self.tx.execute("UPDATE harness_runner_lineage SET entry_count=?3,projection_through=NULL,last_mid=(SELECT last_mid FROM harness_runner_lineage WHERE session_ref=?1 AND lineage=?4),last_assistant_ordinal=(SELECT last_assistant_ordinal FROM harness_runner_lineage WHERE session_ref=?1 AND lineage=?4),latest_attributed_run=(SELECT latest_attributed_run FROM harness_runner_lineage WHERE session_ref=?1 AND lineage=?4) WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,new,end,old])?;
        self.tx.execute("UPDATE harness_runner_window SET row_count=row_count+(SELECT COUNT(*) FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?4) WHERE session_ref=?1 AND lineage=?3", params![self.session_ref,old,new,from])?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn landing_intent<T: serde::de::DeserializeOwned>(
        &self,
        send: &str,
    ) -> rusqlite::Result<Option<T>> {
        self.tx.query_row("SELECT record FROM harness_runner_landing_intent WHERE session_ref=?1 AND send_id=?2", params![self.session_ref,send], |r| r.get::<_,String>(0)).optional()?.map(|s| decode(&s)).transpose()
    }
    #[cfg(test)]
    pub(crate) fn put_landing_intent<T: Serialize>(
        &self,
        send: &str,
        intent: &T,
    ) -> rusqlite::Result<()> {
        self.tx.execute("INSERT INTO harness_runner_landing_intent(session_ref,send_id,record) VALUES (?1,?2,?3)", params![self.session_ref,send,encode(intent)?])?;
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn finish_landing_intent(&self, send: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_landing_intent WHERE session_ref=?1 AND send_id=?2",
            params![self.session_ref, send],
        )?;
        Ok(())
    }
}

/// A stored host message as JSON, with the members every reader relies on: a Pi
/// journal row's top-level id, or an OpenCode message's id, role and parts.
pub(crate) fn stored_entry(text: &str) -> Result<Value, &'static str> {
    let message: Value = serde_json::from_str(text).map_err(|_| "not_json")?;
    if crate::compaction::pi::is_row(&message) {
        if message["id"].as_str().is_none_or(str::is_empty) {
            return Err("message_id_missing");
        }
        return Ok(message);
    }
    if message["info"]["id"].as_str().is_none_or(str::is_empty) {
        return Err("message_id_missing");
    }
    if !message["info"]["role"].is_string() {
        return Err("role_missing");
    }
    if !message["parts"].is_array() {
        return Err("parts_missing");
    }
    Ok(message)
}
