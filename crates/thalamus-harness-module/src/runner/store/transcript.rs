//! Explicit compatibility snapshots for consumers that have not become incremental.
//! Metadata loads never call these adapters. Observation, compaction, and run
//! projections still need full snapshots until their incremental readers replace them.
use super::{decode, encode, entries::*, params, OptionalExtension, Tx};
use crate::runner::{RunRecord, SessionRecord};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub(crate) fn digest(value: &Value) -> String {
    format!("{:x}", Sha256::digest(value.to_string().as_bytes()))
}

pub(crate) struct FullSnapshot {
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
    pub(crate) fn temporary_full_snapshot(&self, lineage: &str) -> rusqlite::Result<FullSnapshot> {
        let page = self.full_entry_snapshot(lineage)?;
        Ok(FullSnapshot {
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
    pub(crate) fn put_transcript(
        &self,
        session: &SessionRecord,
        snapshot: &FullSnapshot,
        attribution: &[Option<String>],
        runs: &[RunRecord],
    ) -> rusqlite::Result<()> {
        let replacement = snapshot.lineage != session.lineage;
        if replacement {
            self.create_lineage(&session.lineage)?;
            self.tx.execute("UPDATE harness_runner_landing_intent SET record=json_set(record,'$.lineage',?3) WHERE session_ref=?1 AND json_extract(record,'$.lineage')=?2", params![self.session_ref,snapshot.lineage,session.lineage])?;
        }
        let start = self.entry_catalog(&session.lineage)?.entry_count as usize;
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
        for (ordinal, raw) in snapshot.history.iter().enumerate().skip(start) {
            let value = super::super::compaction::entry(ordinal as u64, raw)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            let mid = value["info"]["id"]
                .as_str()
                .ok_or(rusqlite::Error::InvalidQuery)?;
            let run_id = attribution.get(ordinal).and_then(Option::as_deref);
            let prior = prior_entries.get(mid).copied();
            let tag_rendered = prior.map(|e| e.tag_rendered).unwrap_or_else(|| {
                run_id
                    .and_then(|id| run_bits.get(id).copied())
                    .unwrap_or(false)
            });
            let semantic = digest(&json!([value["info"]["id"], value["parts"]]));
            let content = digest(&value);
            let own = crate::compaction::opencode::delivered_send(&value);
            let delivery =
                own.then(|| value["info"][crate::compaction::opencode::DELIVERED_SEND].to_string());
            self.append_entries(
                &session.lineage,
                &[EntryInput {
                    mid,
                    raw,
                    written_at: snapshot
                        .written_at
                        .get(ordinal)
                        .copied()
                        .unwrap_or(session.last_activity),
                    role: value["info"]["role"]
                        .as_str()
                        .ok_or(rusqlite::Error::InvalidQuery)?,
                    parent_mid: value["info"]["parentID"].as_str(),
                    origin: if own { "runner" } else { "host" },
                    host_semantic_digest: &semantic,
                    entry_digest: &content,
                    run_id,
                    delivered_as: delivery.as_deref(),
                    anchor_mid: None,
                    tag_rendered,
                }],
                SourceCheckpoint::default(),
            )?;
            for (wire, part) in value["parts"]
                .as_array()
                .ok_or(rusqlite::Error::InvalidQuery)?
                .iter()
                .enumerate()
            {
                // Leave legacy/imported parts without native IDs unmapped; array
                // positions are not substitutes for stable part identity.
                let Some(native_id) = part["id"].as_str().filter(|id| !id.is_empty()) else {
                    continue;
                };
                let mut native_position = wire as u32;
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
                self.tx.execute("INSERT INTO harness_runner_entry_part(session_ref,lineage,mid,wire_part,native_id,native_position,content_digest) VALUES (?1,?2,?3,?4,?5,?6,?7)", params![self.session_ref,session.lineage,mid,wire,native_id,native_position,digest(part)])?;
            }
        }
        if replacement {
            let before = snapshot
                .entries
                .iter()
                .map(|e| e.raw.clone())
                .collect::<Vec<_>>();
            let prefix = before
                .iter()
                .zip(&snapshot.history)
                .take_while(|(a, b)| {
                    serde_json::from_str::<Value>(a).ok() == serde_json::from_str::<Value>(b).ok()
                })
                .count();
            let old = json!({"lineage":snapshot.lineage, "history":before});
            let new = json!({"lineage":session.lineage, "history":snapshot.history});
            super::super::part_identity::replace(self.tx, self.session_ref, &old, &new)?;
            self.tx.execute("INSERT INTO harness_runner_transition(session_ref,old_lineage,new_lineage,prefix_count) VALUES (?1,?2,?3,?4)", params![self.session_ref,snapshot.lineage,session.lineage,prefix])?;
        }
        for (ordinal, run) in attribution.iter().enumerate() {
            if snapshot
                .entries
                .get(ordinal)
                .is_none_or(|entry| entry.run_id == *run)
            {
                continue;
            }
            self.tx.execute("UPDATE harness_runner_entry SET run_id=?4 WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3 AND run_id IS NOT ?4", params![self.session_ref,session.lineage,ordinal,run])?;
        }
        self.tx.execute("UPDATE harness_runner_lineage SET latest_attributed_run=(SELECT run_id FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND run_id IS NOT NULL ORDER BY ordinal DESC LIMIT 1) WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,session.lineage])?;
        Ok(())
    }

    pub(crate) fn pending_transition(&self, lineage: &str) -> rusqlite::Result<Option<String>> {
        self.tx.query_row("SELECT old_lineage FROM harness_runner_transition WHERE session_ref=?1 AND new_lineage=?2 AND completed=0", params![self.session_ref,lineage], |r| r.get(0)).optional()
    }

    pub(crate) fn complete_transition(&self, lineage: &str) -> rusqlite::Result<()> {
        self.tx.execute("UPDATE harness_runner_transition SET completed=1 WHERE session_ref=?1 AND new_lineage=?2", params![self.session_ref,lineage])?;
        for table in [
            "harness_runner_entry",
            "harness_runner_entry_part",
            "harness_runner_lineage",
            "harness_runner_run_summary",
        ] {
            self.tx.execute(&format!("DELETE FROM {table} WHERE session_ref=?1 AND lineage IN (SELECT old_lineage FROM harness_runner_transition WHERE session_ref=?1 AND completed=1) AND lineage NOT IN (SELECT old_lineage FROM harness_runner_transition WHERE session_ref=?1 AND completed=0) AND lineage!=?2"), params![self.session_ref,lineage])?;
        }
        Ok(())
    }

    /// Copies a lineage's rows to a new lineage inside SQLite, so moving a session to a new
    /// lineage without changing its stored entries never loads a transcript body into memory.
    pub(crate) fn copy_lineage(&self, old: &str, new: &str) -> rusqlite::Result<()> {
        self.tx.execute("UPDATE harness_runner_landing_intent SET record=json_set(record,'$.lineage',?3) WHERE session_ref=?1 AND json_extract(record,'$.lineage')=?2", params![self.session_ref,old,new])?;
        self.tx.execute("INSERT INTO harness_runner_lineage SELECT session_ref,?3,entry_count,host_count,last_mid,last_assistant_ordinal,latest_attributed_run,source_epoch,source_revision,source_cursor,tagged_through,projection_through FROM harness_runner_lineage WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,old,new])?;
        self.tx.execute("INSERT INTO harness_runner_entry SELECT session_ref,?3,ordinal,mid,written_at,role,parent_mid,origin,host_semantic_digest,entry_digest,run_id,delivered_as,anchor_mid,tag_rendered,raw_bytes,raw FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,old,new])?;
        self.tx.execute("INSERT INTO harness_runner_entry_part SELECT session_ref,?3,mid,wire_part,native_id,native_position,content_digest FROM harness_runner_entry_part WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,old,new])?;
        Ok(())
    }

    pub(crate) fn landing_intent<T: serde::de::DeserializeOwned>(
        &self,
        send: &str,
    ) -> rusqlite::Result<Option<T>> {
        self.tx.query_row("SELECT record FROM harness_runner_landing_intent WHERE session_ref=?1 AND send_id=?2", params![self.session_ref,send], |r| r.get::<_,String>(0)).optional()?.map(|s| decode(&s)).transpose()
    }
    pub(crate) fn put_landing_intent<T: Serialize>(
        &self,
        send: &str,
        intent: &T,
    ) -> rusqlite::Result<()> {
        self.tx.execute("INSERT INTO harness_runner_landing_intent(session_ref,send_id,record) VALUES (?1,?2,?3)", params![self.session_ref,send,encode(intent)?])?;
        Ok(())
    }
    pub(crate) fn finish_landing_intent(&self, send: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_landing_intent WHERE session_ref=?1 AND send_id=?2",
            params![self.session_ref, send],
        )?;
        Ok(())
    }
}
