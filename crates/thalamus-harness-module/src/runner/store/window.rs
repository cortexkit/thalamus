//! The retained transcript and its lifetime, content-free message identity index.
//! Retries never replace an entry: even a finished OpenCode message can acquire a
//! summary later, but reads must keep the bytes first reported to the runner.
use super::{params, transcript::NewEntry, OptionalExtension, Tx};
use crate::runner::SessionRecord;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RenderedTag {
    pub part_id: String,
    pub n: u64,
}

pub(crate) struct WindowInput<'a> {
    pub entry: NewEntry<'a>,
    pub tags: &'a [RenderedTag],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Assigned {
    pub mid: String,
    pub ordinal: u64,
    pub written_at: u64,
}

/// The native marker messages are host-only; the shim removes both before applying
/// the ordinal view. `first_ordinal` is the first retained runner entry, not a marker.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WindowCut {
    pub first_ordinal: u64,
    pub mid: String,
    pub summary_mid: String,
    pub first_mid: String,
    pub digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub marker_written_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<CutHead>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fold_seed: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CutHead {
    pub mid: String,
    pub digest: String,
    pub written_at: u64,
    pub lineage: String,
    pub through_ordinal: u64,
    pub checkpoint: u64,
}

/// A moved session's adoption cut: its history line starts at `message_count`, and
/// `session.head.cut` reports `head_cut`, the last message the move folded.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, serde::Deserialize)]
pub(crate) struct Adoption {
    pub message_count: u64,
    pub head_cut: cortexkit_role_llm_runner::read::HeadCut,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct WindowHead {
    pub first_ordinal: u64,
    pub cut: Option<WindowCut>,
    pub render_tags: bool,
}

impl Tx<'_> {
    pub(crate) fn last_assistant_of_run(
        &self,
        lineage: &str,
        run: &str,
    ) -> rusqlite::Result<Option<super::entries::Entry>> {
        self.tx.query_row(&format!("SELECT {} FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND run_id=?3 AND role='assistant' ORDER BY ordinal DESC LIMIT 1", super::entries::COLUMNS), params![self.session_ref,lineage,run], super::entries::extract).optional().and_then(|e| self.hydrate_one(e))
    }
    pub(crate) fn window_is_open(&self) -> rusqlite::Result<bool> {
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_window_transport WHERE session_ref=?1)",
            [self.session_ref],
            |r| r.get(0),
        )
    }

    /// Older sessions lack the verified anchor and frozen entry state required by
    /// window reads. Refuse their operations without modifying their stored rows.
    pub(super) fn require_window_session(&self) -> rusqlite::Result<()> {
        let legacy = self.window_session_is_legacy()?;
        if legacy {
            return Err(rusqlite::Error::InvalidParameterName(
                "runner_session_predates_window_store".into(),
            ));
        }
        Ok(())
    }
    pub(crate) fn window_session_is_legacy(&self) -> rusqlite::Result<bool> {
        self.tx.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_session s WHERE s.session_ref=?1 AND json_extract(s.record,'$.expired_at') IS NULL AND NOT EXISTS(SELECT 1 FROM harness_runner_window w WHERE w.session_ref=s.session_ref AND w.lineage=json_extract(s.record,'$.lineage')))", [self.session_ref], |r| r.get(0))
    }
    /// Shared open/watch state. The admitted session bit, not the presence of a
    /// provider, decides whether new messages render tags.
    pub(crate) fn window_head(&self, lineage: &str) -> rusqlite::Result<WindowHead> {
        self.require_window_session()?;
        let session: Option<SessionRecord> = self.session()?;
        Ok(WindowHead {
            first_ordinal: self.window_first(lineage)?,
            cut: self.window_cut(lineage)?,
            render_tags: session.is_some_and(|session| session.render_tags),
        })
    }
    pub(crate) fn window_first(&self, lineage: &str) -> rusqlite::Result<u64> {
        let installed: bool = self.tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='harness_runner_window')", [], |r| r.get(0))?;
        if !installed {
            return Ok(0);
        }
        Ok(self.tx.query_row("SELECT first_ordinal FROM harness_runner_window WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,lineage], |r| r.get(0)).optional()?.unwrap_or(1))
    }

    pub(crate) fn window_len(&self, lineage: &str) -> rusqlite::Result<u64> {
        self.tx.query_row(
            "SELECT row_count FROM harness_runner_window WHERE session_ref=?1 AND lineage=?2",
            params![self.session_ref, lineage],
            |row| row.get(0),
        )
    }

    pub(crate) fn window_writers(
        &self,
        lineage: &str,
    ) -> rusqlite::Result<Vec<(u64, String, bool)>> {
        self.tx.prepare("SELECT ordinal,mid,tag_rendered FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 ORDER BY ordinal")?.query_map(params![self.session_ref,lineage],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?)))?.collect()
    }

    pub(crate) fn ordinal_at_index(
        &self,
        lineage: &str,
        index: usize,
    ) -> rusqlite::Result<Option<u64>> {
        self.tx.query_row("SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 ORDER BY ordinal LIMIT 1 OFFSET ?3", params![self.session_ref,lineage,index], |row| row.get(0)).optional()
    }

    pub(crate) fn message_assignment(&self, mid: &str) -> rusqlite::Result<Option<Assigned>> {
        self.tx.query_row("SELECT ordinal,written_at FROM harness_runner_message_index WHERE session_ref=?1 AND mid=?2", params![self.session_ref,mid], |r| Ok(Assigned { mid: mid.to_owned(), ordinal: r.get(0)?, written_at: r.get(1)? })).optional()
    }

    pub(crate) fn page_ordinals(
        &self,
        lineage: &str,
        from: Option<u64>,
        limit: usize,
    ) -> rusqlite::Result<Vec<u64>> {
        let order = if from.is_some() { "ASC" } else { "DESC" };
        self.tx.prepare(&format!("SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?3 ORDER BY ordinal {order} LIMIT ?4"))?.query_map(params![self.session_ref,lineage,from.unwrap_or(0),limit], |row| row.get(0))?.collect()
    }

    pub(crate) fn indexed_mid(&self, ordinal: u64) -> rusqlite::Result<Option<String>> {
        let active: Option<String> = self.tx.query_row("SELECT e.mid FROM harness_runner_entry e JOIN harness_runner_session s ON e.session_ref=s.session_ref AND e.lineage=json_extract(s.record,'$.lineage') WHERE e.session_ref=?1 AND e.ordinal=?2", params![self.session_ref,ordinal], |row|row.get(0)).optional()?;
        if active.is_some() {
            return Ok(active);
        }
        let mids = self.tx.prepare("SELECT mid FROM harness_runner_message_index WHERE session_ref=?1 AND ordinal=?2 ORDER BY mid LIMIT 2")?.query_map(params![self.session_ref,ordinal], |r| r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        match mids.as_slice() {
            [] => Ok(None),
            [mid] => Ok(Some(mid.clone())),
            _ => Err(rusqlite::Error::InvalidParameterName(
                "ambiguous_message_ordinal".into(),
            )),
        }
    }

    pub(crate) fn window_cut(&self, lineage: &str) -> rusqlite::Result<Option<WindowCut>> {
        let raw: Option<String> = self
            .tx
            .query_row(
                "SELECT cut FROM harness_runner_window WHERE session_ref=?1 AND lineage=?2",
                params![self.session_ref, lineage],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        raw.map(|raw| {
            serde_json::from_str(&raw)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
        })
        .transpose()
    }

    pub(crate) fn cut_at_marker(&self, mid: &str) -> rusqlite::Result<Option<WindowCut>> {
        let raw: Option<String> = self.tx.query_row("SELECT cut FROM harness_runner_window WHERE session_ref=?1 AND json_extract(cut,'$.mid')=?2 LIMIT 1", params![self.session_ref,mid], |row| row.get(0)).optional()?;
        raw.map(|raw| {
            serde_json::from_str(&raw)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
        })
        .transpose()
    }

    /// The adoption cut recorded for `lineage`: where a moved session's lineage starts and
    /// the last message the move folded (llm-runner §4.3). Kept in the session's
    /// transport state, beside the lineage it belongs to.
    pub(crate) fn adoption(&self, lineage: &str) -> rusqlite::Result<Option<Adoption>> {
        let (_, state) = self.transport()?;
        let adoption = &state["adoption"];
        if adoption["lineage"] != lineage {
            return Ok(None);
        }
        Ok(serde_json::from_value(adoption["cut"].clone()).ok())
    }

    pub(crate) fn set_adoption(&self, lineage: &str, adoption: &Adoption) -> rusqlite::Result<()> {
        let mut state = self.lineage_transport(lineage)?;
        state["adoption"] = serde_json::json!({"lineage": lineage, "cut": adoption});
        self.put_transport(&state).map(drop)
    }

    /// Whether the plugin has told the module where a head's window starts: the key on
    /// its first window message, or that it has none (`window_marker` on open).
    pub(crate) fn anchor_checked(&self, lineage: &str) -> rusqlite::Result<bool> {
        Ok(self.transport()?.1["anchor_checked"] == lineage)
    }

    pub(crate) fn set_anchor_checked(&self, lineage: &str) -> rusqlite::Result<()> {
        let mut state = self.lineage_transport(lineage)?;
        state["anchor_checked"] = serde_json::json!(lineage);
        self.put_transport(&state).map(drop)
    }

    /// The transport state for `lineage`, started fresh when it describes another
    /// lineage, as preparing a window does, and marked for the window to be prepared.
    fn lineage_transport(&self, lineage: &str) -> rusqlite::Result<serde_json::Value> {
        let (_, mut state) = self.transport()?;
        if state["lineage"] != lineage {
            state = serde_json::json!({"lineage": lineage, "view_dirty": true});
        }
        Ok(state)
    }

    /// Start a lineage's window at `first_ordinal`, a moved session's adoption cut
    /// (llm-runner §4.3), so its first counted message takes that ordinal. A window
    /// that already holds entries keeps them, and the answer says whether they start
    /// there: an adoption cut never renumbers stored messages.
    pub(crate) fn anchor_window(
        &self,
        lineage: &str,
        first_ordinal: u64,
    ) -> rusqlite::Result<bool> {
        // Setup can run before the lineage's first message is stored, so its rows may
        // not exist yet: create them here, and `create_lineage` keeps them.
        self.create_lineage(lineage)?;
        if self.window_len(lineage)? > 0 {
            return Ok(self.window_first(lineage)? == first_ordinal);
        }
        self.tx.execute("UPDATE harness_runner_lineage SET entry_count=?3,projection_through=?3,last_mid=NULL,last_assistant_ordinal=NULL,latest_attributed_run=NULL,host_count=0 WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,lineage,first_ordinal])?;
        self.tx.execute(
            "UPDATE harness_runner_window SET first_ordinal=?3 WHERE session_ref=?1 AND lineage=?2",
            params![self.session_ref, lineage, first_ordinal],
        )?;
        Ok(true)
    }

    pub(crate) fn set_window_cut(
        &self,
        lineage: &str,
        cut: Option<&WindowCut>,
    ) -> rusqlite::Result<()> {
        let encoded = cut
            .map(serde_json::to_string)
            .transpose()
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        self.tx.execute("UPDATE harness_runner_window SET cut=?3, first_ordinal=COALESCE(?4, first_ordinal) WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,lineage,encoded,cut.map(|cut| cut.first_ordinal)])?;
        if let Some(cut) = cut {
            if self.window_len(lineage)? == 0 {
                self.tx.execute("UPDATE harness_runner_lineage SET entry_count=?3,projection_through=?3,last_mid=NULL,last_assistant_ordinal=NULL,latest_attributed_run=NULL,host_count=0 WHERE session_ref=?1 AND lineage=?2",params![self.session_ref,lineage,cut.first_ordinal])?;
            }
        }
        Ok(())
    }

    /// Ingest a batch in the caller's session transaction. Assignment acknowledgements
    /// include retries, even when a cut already discarded their content. No entry body
    /// is reread to recognize an id; the index remains authoritative after a cut.
    pub(crate) fn ingest_window(
        &self,
        session: &SessionRecord,
        inputs: &[WindowInput<'_>],
        cut: Option<&WindowCut>,
    ) -> rusqlite::Result<Vec<Assigned>> {
        self.require_window_session()?;
        let values: Vec<serde_json::Value> = inputs
            .iter()
            .map(|input| serde_json::from_str(input.entry.raw))
            .collect::<Result<_, _>>()
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        let codec = super::entry_codec::for_session(session)?;
        let decoded: Vec<_> = values.iter().map(|value| codec.decode(value)).collect();
        self.ingest_decoded_window(session, inputs, &decoded, cut)
    }

    pub(crate) fn ingest_decoded_window(
        &self,
        session: &SessionRecord,
        inputs: &[WindowInput<'_>],
        decoded: &[super::entry_codec::DecodedEntry<'_>],
        cut: Option<&WindowCut>,
    ) -> rusqlite::Result<Vec<Assigned>> {
        if inputs.len() != decoded.len() {
            return Err(rusqlite::Error::InvalidQuery);
        }
        self.require_window_session()?;
        let lineage = &session.lineage;
        let mut assigned = Vec::with_capacity(inputs.len());
        let crash_edits = self.crash_edits()?;
        let mut messages = Vec::with_capacity(inputs.len());
        for (input, entry) in inputs.iter().zip(decoded) {
            let mid = entry
                .mid
                .filter(|mid| !mid.is_empty())
                .ok_or(rusqlite::Error::InvalidQuery)?
                .to_owned();
            messages.push((mid, entry, input));
        }
        let (_, state) = self.transport()?;
        let pending = state["native_pending"]
            .as_object()
            .cloned()
            .unwrap_or_default();
        let positions: std::collections::BTreeMap<_, _> = messages
            .iter()
            .enumerate()
            .map(|(at, (mid, _, _))| (mid.as_str(), at))
            .collect();
        let mut before = std::collections::BTreeSet::new();
        let mut unfinished = std::collections::BTreeSet::new();
        let mut outside = std::collections::BTreeSet::new();
        for (mid, fence) in &pending {
            if self.message_assignment(mid)?.is_some() {
                continue;
            }
            if let Some(at) = positions.get(mid.as_str()) {
                before.insert(*at);
                if fence["settled"] != true {
                    unfinished.insert(*at);
                }
            } else {
                outside.insert((fence["created"].as_u64().unwrap_or(0), mid.as_str()));
            }
        }
        for (position, (mid, entry, input)) in messages.iter().enumerate() {
            let mid = mid.as_str();
            let value = entry.value;
            if crash_edits.iter().any(|edit| edit.mid == mid) {
                for part in entry.native_parts.iter().flatten() {
                    self.tx.execute("UPDATE harness_runner_crash_edit SET native_position=CASE WHEN content_digest IS NULL OR content_digest=?5 THEN ?4 ELSE NULL END WHERE session_ref=?1 AND native_mid=?2 AND part_key=?3", params![self.session_ref,mid,part.id,part.wire,part.digest])?;
                }
            }
            if let Some(existing) = self.message_assignment(mid)? {
                assigned.push(existing);
                continue;
            }
            let created = entry.created;
            let native = entry.native;
            // A response follows its parent input even when native creation
            // timestamps tie; that unfinished response cannot fence its parent.
            let blocked = native
                && (unfinished.contains(&position)
                    || before.first().is_some_and(|at| *at < position)
                    || outside
                        .iter()
                        .find(|(_, other)| {
                            pending
                                .get(*other)
                                .is_none_or(|fence| fence["parent"].as_str() != Some(mid))
                        })
                        .is_some_and(|key| key.0 == 0 || created == 0 || *key < (created, mid)));
            if blocked {
                for (id, message, _) in &messages[position..] {
                    self.defer_native_input(id, message.value, message.settled)?;
                }
                break;
            }
            // The catalog retains the ordinal high-water mark even when the
            // retained window is empty.
            let next = self.entry_catalog(lineage)?.entry_count;
            let catalog = self.entry_catalog(lineage)?;
            if catalog.entry_count != next {
                if catalog.entry_count != 0 {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                self.tx.execute("UPDATE harness_runner_lineage SET entry_count=?3,projection_through=?3 WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,lineage,next])?;
                self.tx.execute("INSERT INTO harness_runner_window(session_ref,lineage,first_ordinal) VALUES (?1,?2,?3) ON CONFLICT(session_ref,lineage) DO UPDATE SET first_ordinal=excluded.first_ordinal", params![self.session_ref,lineage,next])?;
            }
            self.insert_entry(session, entry, input.entry, &crash_edits)?;
            if let (Some(hints), Some(run_id)) = (&self.step_hints, input.entry.run_id) {
                let cancelled = self
                    .run_state::<super::super::RunRecord>(run_id)
                    .ok()
                    .flatten()
                    .is_some_and(|run| run.cancel_requested);
                if let Some(hint) = super::super::step_events::notice(
                    session,
                    value,
                    run_id,
                    next,
                    input.entry.written_at,
                    cancelled,
                ) {
                    hints.borrow_mut().push(hint);
                }
            }
            before.remove(&position);
            unfinished.remove(&position);
            self.forget_pending_native(mid)?;
            for tag in input.tags {
                self.tx.execute("INSERT INTO harness_runner_window_tag(session_ref,lineage,mid,part_id,n) VALUES (?1,?2,?3,?4,?5)", params![self.session_ref,lineage,mid,tag.part_id,tag.n])?;
            }
            assigned.push(
                self.message_assignment(mid)?
                    .ok_or(rusqlite::Error::InvalidQuery)?,
            );
        }
        if let Some(cut) = cut {
            self.advance_window(lineage, cut)?;
        }
        if let Some(mut cut) = self
            .window_cut(lineage)?
            .filter(|cut| cut.first_mid.is_empty())
        {
            if let Some(mid) = self.entry_mid(lineage, cut.first_ordinal)? {
                cut.first_mid = mid;
                self.set_window_cut(lineage, Some(&cut))?;
            }
        }
        Ok(assigned)
    }

    /// Record the cut and reclaim its prefix in the same transaction. The lifetime
    /// index is deliberately untouched. A predecessor fact row carries the run fold
    /// through a window that begins in the middle of a tool call or a run.
    pub(crate) fn advance_window(&self, lineage: &str, cut: &WindowCut) -> rusqlite::Result<()> {
        let head = self.window_head(lineage)?;
        if head.cut.as_ref() == Some(cut) {
            return Ok(());
        }
        let first = head.first_ordinal;
        let end = self.entry_catalog(lineage)?.entry_count;
        if cut.first_ordinal < first || cut.first_ordinal > end {
            return Err(rusqlite::Error::InvalidQuery);
        }
        if !(cut.first_ordinal == end && cut.first_mid.is_empty())
            && self.entry_mid(lineage, cut.first_ordinal)?.as_deref()
                != Some(cut.first_mid.as_str())
        {
            return Err(rusqlite::Error::InvalidParameterName(
                "cut_first_mid_mismatch".into(),
            ));
        }
        let encoded = serde_json::to_string(cut)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        self.tx.execute("INSERT INTO harness_runner_window(session_ref,lineage,first_ordinal,seed_required,cut) VALUES (?1,?2,?3,1,?4) ON CONFLICT(session_ref,lineage) DO UPDATE SET first_ordinal=excluded.first_ordinal,seed_required=1,cut=excluded.cut", params![self.session_ref,lineage,cut.first_ordinal,encoded])?;
        self.tx.execute(
            "DELETE FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal<?3",
            params![self.session_ref, lineage, cut.first_ordinal],
        )?;
        self.tx.execute("UPDATE harness_runner_window SET row_count=(SELECT COUNT(*) FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2) WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,lineage])?;
        self.tx.execute("DELETE FROM harness_runner_entry_media WHERE session_ref=?1 AND lineage=?2 AND ordinal<?3", params![self.session_ref,lineage,cut.first_ordinal])?;
        self.tx.execute("DELETE FROM harness_runner_media WHERE session_ref=?1 AND lineage=?2 AND NOT EXISTS(SELECT 1 FROM harness_runner_entry e WHERE e.session_ref=?1 AND e.lineage=?2 AND e.mid=harness_runner_media.mid)", params![self.session_ref,lineage])?;
        self.tx.execute("DELETE FROM harness_runner_entry_part WHERE session_ref=?1 AND lineage=?2 AND NOT EXISTS(SELECT 1 FROM harness_runner_entry e WHERE e.session_ref=?1 AND e.lineage=?2 AND e.mid=harness_runner_entry_part.mid)", params![self.session_ref,lineage])?;
        self.tx.execute("DELETE FROM harness_runner_window_tag WHERE session_ref=?1 AND lineage=?2 AND NOT EXISTS(SELECT 1 FROM harness_runner_entry e WHERE e.session_ref=?1 AND e.lineage=?2 AND e.mid=harness_runner_window_tag.mid)", params![self.session_ref,lineage])?;
        self.prune_window_facts(lineage)?;
        Ok(())
    }

    pub(crate) fn prepared_cut<T: serde::de::DeserializeOwned>(
        &self,
    ) -> rusqlite::Result<Option<T>> {
        let raw: Option<String> = self
            .tx
            .query_row(
                "SELECT record FROM harness_runner_resync WHERE session_ref=?1",
                [self.session_ref],
                |row| row.get(0),
            )
            .optional()?;
        raw.map(|raw| {
            serde_json::from_str(&raw)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
        })
        .transpose()
    }

    pub(crate) fn put_prepared_cut<T: Serialize>(&self, prepared: &T) -> rusqlite::Result<()> {
        let raw = serde_json::to_string(prepared)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        self.tx.execute("INSERT INTO harness_runner_resync VALUES (?1,?2) ON CONFLICT(session_ref) DO UPDATE SET record=excluded.record", params![self.session_ref,raw])?;
        Ok(())
    }

    pub(crate) fn clear_prepared_cut(&self) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_resync WHERE session_ref=?1",
            [self.session_ref],
        )?;
        Ok(())
    }

    /// The session's tag checkpoint, read in this transaction together with the lineage
    /// it belongs to. A cut commits both at once.
    pub(crate) fn tag_checkpoint(
        &self,
        tags: &thalamus_runner_core::TagStore,
    ) -> rusqlite::Result<u64> {
        let anchor = tags
            .anchor_on(self.tx, self.session_ref)?
            .map_err(|error| {
                tracing::warn!(target: "runner", %error, "tag anchor unreadable");
                rusqlite::Error::InvalidQuery
            })?;
        let thalamus_runner_core::computed::AnchorSource::Stored { checkpoint, .. } = anchor;
        Ok(checkpoint)
    }

    pub(crate) fn cut_numbering_anchor(&self, checkpoint: u64) -> rusqlite::Result<()> {
        let checkpoint = i64::try_from(checkpoint).map_err(|_| rusqlite::Error::InvalidQuery)?;
        let prior: i64 = self
            .tx
            .query_row(
                "SELECT checkpoint FROM runner_tag_anchor WHERE session_id=?1",
                [self.session_ref],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or(0);
        if checkpoint < prior {
            return Err(rusqlite::Error::InvalidQuery);
        }
        self.tx.execute("INSERT INTO runner_tag_anchor(session_id,checkpoint,cut_mid) VALUES (?1,?2,NULL) ON CONFLICT(session_id) DO UPDATE SET checkpoint=excluded.checkpoint,cut_mid=NULL",params![self.session_ref,checkpoint])?;
        Ok(())
    }

    pub(super) fn prune_window_facts(&self, lineage: &str) -> rusqlite::Result<()> {
        let first = self.window_first(lineage)?;
        self.tx.execute("DELETE FROM harness_runner_entry_fact WHERE session_ref=?1 AND lineage=?2 AND ordinal<?3 AND ordinal NOT IN (SELECT ordinal FROM harness_runner_entry_fact WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3-1 UNION SELECT model_user FROM harness_runner_entry_fact WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3-1 AND model_user IS NOT NULL UNION SELECT marker_user FROM harness_runner_entry_fact WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3-1 AND marker_user IS NOT NULL UNION SELECT path_entry FROM harness_runner_entry_fact WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3-1 AND path_entry IS NOT NULL UNION SELECT reading FROM harness_runner_entry_fact WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3-1 AND reading IS NOT NULL UNION SELECT overflow FROM harness_runner_entry_fact WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3-1 AND overflow IS NOT NULL)", params![self.session_ref,lineage,first])?;
        Ok(())
    }
}

impl Tx<'_> {
    pub(crate) fn refuse_window(&mut self, reason: &str, now: u64) -> rusqlite::Result<()> {
        let session: SessionRecord = self.session()?.ok_or(rusqlite::Error::InvalidQuery)?;
        let mut runs = self.live_runs::<crate::runner::RunRecord>()?;
        if let Some(run) = runs
            .iter_mut()
            .rev()
            .find(|run| run.lineage == session.lineage && !run.terminal())
        {
            run.state = "interrupted".into();
            run.reason = Some(reason.to_owned());
            run.ended_at = Some(now);
            self.put_run_state(&run.run_id, run)?;
            self.event(
                json!({"event":"run_ended","run_id":run.run_id,"state":run.state,"reason":reason}),
            );
        }
        Ok(())
    }

    pub(crate) fn render_seq(&self) -> rusqlite::Result<u64> {
        let stored = self
            .session::<Value>()?
            .and_then(|row| row["render_seq"].as_u64())
            .unwrap_or(0);
        Ok(stored.max(
            self.high_water
                .map_or(0, |handle| handle.floor(crate::high_water::RENDERS.name)),
        ))
    }

    pub(crate) fn activate_setup_lifetime(&self, lineage: &str) -> rusqlite::Result<()> {
        let retired:bool=self.tx.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=?1 AND lineage=?2)",rusqlite::params![self.session_ref,lineage],|row|row.get(0))?;
        if retired {
            return Err(rusqlite::Error::InvalidParameterName(
                "retired session writer".into(),
            ));
        }
        thalamus_runner_core::retention::activate(self.tx, self.session_ref)
    }

    pub(crate) fn record_renders(&self, count: u64) -> rusqlite::Result<u64> {
        // The peer supplies evidence, never a replacement counter. A replay can
        // advance this conservative fence but cannot reset or lower it.
        let current = self.render_seq()?;
        if count == 0 {
            return Ok(current);
        }
        let next = current
            .checked_add(count)
            .ok_or(rusqlite::Error::InvalidQuery)?;
        if let Some(handle) = self.high_water {
            handle
                .admit(self.tx, crate::high_water::RENDERS.name, count)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        }
        self.tx.execute("UPDATE harness_runner_session SET record=json_set(record,'$.render_seq',?2) WHERE session_ref=?1", rusqlite::params![self.session_ref,next])?;
        Ok(next)
    }

    pub(crate) fn transport(&self) -> rusqlite::Result<(u64, Value)> {
        Ok(self
            .tx
            .query_row(
                "SELECT seq,record FROM harness_runner_window_transport WHERE session_ref=?1",
                [self.session_ref],
                |row| Ok((row.get(0)?, row.get::<_, String>(1)?)),
            )
            .optional()?
            .map(|(seq, raw)| {
                serde_json::from_str(&raw)
                    .map(|value| (seq, value))
                    .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
            })
            .transpose()?
            .unwrap_or((0, json!({}))))
    }

    pub(crate) fn put_transport(&self, value: &Value) -> rusqlite::Result<u64> {
        if value.get("view").is_some() {
            return Err(rusqlite::Error::InvalidQuery);
        }
        let (seq, prior) = self.transport()?;
        if prior == *value {
            return Ok(seq);
        }
        let seq = seq.checked_add(1).ok_or(rusqlite::Error::InvalidQuery)?;
        self.tx.execute(
            "INSERT INTO harness_runner_window_transport(session_ref,seq,record) VALUES (?1,?2,?3) ON CONFLICT(session_ref) DO UPDATE SET seq=excluded.seq,record=excluded.record",
            params![self.session_ref, seq, value.to_string()],
        )?;
        Ok(seq)
    }

    /// The large immutable render is separate from frequently changing evidence.
    /// Batch writers use only `transport`; open and changed-view watch replies use
    /// this row outside the ingest transaction.
    pub(crate) fn stored_view(&self, lineage: &str) -> rusqlite::Result<Option<Value>> {
        let raw = self
            .tx
            .query_row(
                "SELECT record FROM harness_runner_window_view WHERE session_ref=?1 AND lineage=?2",
                params![self.session_ref, lineage],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        raw.map(|raw| {
            super::records::view_decoded(raw.len());
            serde_json::from_str(&raw)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
        })
        .transpose()
    }

    pub(crate) fn put_view(&self, lineage: &str, view: &Value) -> rusqlite::Result<u64> {
        let raw = view.to_string();
        super::records::view_encoded(raw.len());
        let prior = self
            .tx
            .query_row(
                "SELECT lineage,seq,record FROM harness_runner_window_view WHERE session_ref=?1",
                [self.session_ref],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, u64>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                },
            )
            .optional()?;
        if let Some((prior_lineage, seq, prior)) = prior {
            super::records::view_decoded(prior.len());
            if prior_lineage == lineage && prior == raw {
                return Ok(seq);
            }
        }
        let (seq, mut state) = self.transport()?;
        let next = seq.checked_add(1).ok_or(rusqlite::Error::InvalidQuery)?;
        state["view_seq"] = serde_json::json!(next);
        state["view_version"] = view["view_version"].clone();
        let seq = self.put_transport(&state)?;
        self.tx.execute("INSERT INTO harness_runner_window_view(session_ref,lineage,seq,record) VALUES (?1,?2,?3,?4) ON CONFLICT(session_ref) DO UPDATE SET lineage=excluded.lineage,seq=excluded.seq,record=excluded.record",params![self.session_ref,lineage,seq,raw])?;
        Ok(seq)
    }

    pub(crate) fn view_for_send(
        &self,
        lineage: &str,
        after_seq: Option<u64>,
    ) -> rusqlite::Result<Option<Value>> {
        let (_, state) = self.transport()?;
        let view_seq = state["view_seq"].as_u64().unwrap_or(0);
        if after_seq.is_some_and(|after| view_seq <= after) {
            return Ok(None);
        }
        let view = self
            .stored_view(lineage)?
            .ok_or(rusqlite::Error::InvalidQuery)?;
        #[cfg(test)]
        super::records::view_encoded(view.to_string().len());
        Ok(Some(view))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::{
        store::{
            entries::{EntryInput, SourceCheckpoint},
            Store,
        },
        tests::{fixture, owner, Fixture},
    };
    use serde_json::{json, Value};

    async fn setup() -> (Fixture, SessionRecord) {
        let f = fixture();
        f.call(&owner(), "session.send", json!({"send_id":"window-start","prompt":"hello","model":{"provider":"anthropic","model":"claude-opus-5"}})).await.unwrap();
        let key = owner().session_ref().unwrap();
        let mut session: SessionRecord = f
            .runner
            .store
            .snapshot(&key, |tx| tx.session())
            .unwrap()
            .unwrap();
        session.key = key;
        session.lineage = "window-test".into();
        f.runner
            .store
            .write(&session.key, |tx| tx.create_lineage(&session.lineage))
            .unwrap();
        (f, session)
    }

    fn message(mid: &str) -> Value {
        json!({"info":{"id":mid,"role":"assistant","time":{"created":1,"completed":2},"finish":"stop"},"parts":[{"id":format!("part-{mid}"),"type":"text","text":"original"}]})
    }

    fn ingest(
        store: &Store,
        session: &SessionRecord,
        messages: &[Value],
        cut: Option<&WindowCut>,
    ) -> Vec<Assigned> {
        let raw: Vec<_> = messages.iter().map(Value::to_string).collect();
        let tags = vec![RenderedTag {
            part_id: "part-m1".into(),
            n: 7,
        }];
        let inputs: Vec<_> = raw
            .iter()
            .map(|raw| WindowInput {
                entry: NewEntry {
                    raw,
                    written_at: 42,
                    run_id: None,
                    delivered_as: None,
                    tag_rendered: true,
                },
                tags: &tags,
            })
            .collect();
        let cut = cut.map(|cut| {
            let mut cut = cut.clone();
            cut.first_mid = store
                .snapshot(&session.key, |tx| {
                    tx.entry_mid(&session.lineage, cut.first_ordinal)
                })
                .unwrap()
                .unwrap();
            cut
        });
        store
            .write(&session.key, |tx| {
                tx.ingest_window(session, &inputs, cut.as_ref())
            })
            .unwrap()
    }

    fn cut(first_ordinal: u64) -> WindowCut {
        WindowCut {
            marker_written_at: None,
            fold_seed: None,
            head: None,
            first_ordinal,
            mid: "marker".into(),
            summary_mid: "summary".into(),
            first_mid: String::new(),
            digest: "digest".into(),
        }
    }

    #[tokio::test]
    async fn ingest_is_idempotent_by_message_id() {
        let (f, s) = setup().await;
        let rows = [message("m1"), message("m2")];
        let first = ingest(&f.runner.store, &s, &rows, None);
        assert_eq!(ingest(&f.runner.store, &s, &rows, None), first);
        f.runner.store.snapshot(&s.key, |tx| {
            assert_eq!(tx.full_entry_snapshot(&s.lineage)?.entries.len(), 2);
            assert_eq!(tx.tx.query_row("SELECT COUNT(*) FROM harness_runner_window_tag WHERE session_ref=?1 AND lineage=?2", params![s.key,s.lineage], |r| r.get::<_, u64>(0))?, 2);
            Ok(())
        }).unwrap();
    }

    #[tokio::test]
    async fn finished_fields_freeze_at_first_read() {
        let (f, s) = setup().await;
        let original = message("m1");
        let assigned = ingest(&f.runner.store, &s, std::slice::from_ref(&original), None);
        let mut later = original.clone();
        later["info"]["summary"] = json!({"title":"changed after finish"});
        later["parts"][0]["text"] = json!("changed later");
        assert_eq!(ingest(&f.runner.store, &s, &[later], None), assigned);
        f.runner
            .store
            .snapshot(&s.key, |tx| {
                let entry = tx.entry_by_mid(&s.lineage, "m1")?.unwrap();
                assert_eq!(serde_json::from_str::<Value>(&entry.raw).unwrap(), original);
                assert_eq!(entry.written_at, 42);
                Ok(())
            })
            .unwrap();
    }

    #[tokio::test]
    async fn entries_below_a_new_cut_are_dropped() {
        let (f, s) = setup().await;
        let assigned = ingest(
            &f.runner.store,
            &s,
            &[message("m0"), message("m1"), message("m2")],
            None,
        );
        let first = assigned[2].ordinal;
        ingest(&f.runner.store, &s, &[], Some(&cut(first)));
        f.runner
            .store
            .snapshot(&s.key, |tx| {
                let page = tx.full_entry_snapshot(&s.lineage)?;
                assert_eq!(
                    page.entries.iter().map(|e| e.ordinal).collect::<Vec<_>>(),
                    [first]
                );
                for a in &assigned {
                    assert_eq!(tx.message_assignment(&a.mid)?, Some(a.clone()));
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(
            ingest(&f.runner.store, &s, &[message("m0")], None),
            assigned[..1]
        );
        let next = ingest(&f.runner.store, &s, &[message("m3")], None);
        assert_eq!(next[0].ordinal, first + 1);
        let source = crate::runner::compaction_source::StoredLineage::open(
            &f.runner.store,
            &s.key,
            &s.lineage,
        )
        .unwrap();
        use thalamus_runner_core::compaction::source::Source;
        assert_eq!(source.first(), Some(first));
        assert_eq!(source.len(), 2);
        assert_eq!(source.mid_at_index(0).unwrap().as_deref(), Some("m2"));
        assert_eq!(
            source
                .rebuild_snapshot()
                .unwrap()
                .iter()
                .map(|e| e.ordinal)
                .collect::<Vec<_>>(),
            [first, first + 1]
        );
    }

    #[tokio::test]
    async fn cut_reclaims_media_index_rows_with_their_messages() {
        let (f, s) = setup().await;
        let mut old = message("m0");
        old["parts"].as_array_mut().unwrap().push(json!({"id":"photo","type":"file","mime":"image/png","url":"data:image/png;base64,aGk="}));
        let assigned = ingest(
            &f.runner.store,
            &s,
            &[old, message("m1"), message("m2")],
            None,
        );
        let digest = cortexkit_role_llm_runner::content_digest::sha256_hex(b"hi");
        assert!(f
            .runner
            .store
            .snapshot(&s.key, |tx| tx.indexed_media(&s.lineage, &digest))
            .unwrap()
            .is_some());
        ingest(&f.runner.store, &s, &[], Some(&cut(assigned[2].ordinal)));
        assert!(f
            .runner
            .store
            .snapshot(&s.key, |tx| tx.indexed_media(&s.lineage, &digest))
            .unwrap()
            .is_none());
        assert!(f
            .runner
            .store
            .snapshot(&s.key, |tx| tx.message_assignment("m0"))
            .unwrap()
            .is_some());
    }

    fn prompt(mid: &str, model: &str) -> Value {
        json!({"info":{"id":mid,"role":"user","model":{"providerID":"anthropic","modelID":model}},"parts":[{"id":format!("p-{mid}"),"type":"text","text":"prompt"}]})
    }

    fn tool_step(mid: &str, finish: Option<&str>, status: &str, error: Option<&str>) -> Value {
        let mut m = json!({"info":{"id":mid,"role":"assistant","time":{"completed":2}},"parts":[
            {"id":format!("r-{mid}"),"type":"reasoning","text":"plan","metadata":{"anthropic":{"signature":"sig"}}},
            {"id":format!("t-{mid}"),"type":"tool","callID":"call","tool":"read","state":{"status":status,"input":{},"output":"out","error":"aborted","metadata":{"interrupted":status=="error"}}}
        ]});
        if let Some(finish) = finish {
            m["info"]["finish"] = json!(finish);
        }
        if let Some(error) = error {
            m["info"]["error"] = json!({"name":error});
        }
        m
    }

    #[tokio::test]
    async fn run_fold_survives_dropping_entries_below_a_cut() {
        use thalamus_runner_core::compaction::source::Source;
        let (f, template) = setup().await;
        let mut trials = 0;
        for model in [
            "claude-opus-5-5",
            "claude-haiku-5-5",
            "claude-opus-4-5",
            "unplaceable",
        ] {
            let u = |id| prompt(id, model);
            let tool = |finish, status, error| tool_step("a1", finish, status, error);
            let send = json!({"info":{"id":"send","role":"user","thalamus_delivery":{"mode":"tool_result"}},"parts":[{"type":"text","text":"steer"}]});
            let mut bare = tool(None, "error", Some("MessageAbortedError"));
            bare["parts"].as_array_mut().unwrap().truncate(1);
            let cases = [
                vec![
                    u("u1"),
                    tool(Some("tool-calls"), "completed", None),
                    u("steer"),
                ],
                vec![u("u1"), tool(Some("stop"), "completed", None), u("steer")],
                vec![u("u1"), tool(None, "running", None), u("steer")],
                vec![
                    u("u1"),
                    tool(Some("tool-calls"), "completed", None),
                    u("steer"),
                    tool_step("a2", Some("tool-calls"), "completed", None),
                    u("queued"),
                ],
                vec![
                    u("u1"),
                    tool(Some("tool-calls"), "completed", None),
                    message("answer"),
                    send.clone(),
                ],
                vec![
                    u("u1"),
                    tool(Some("tool-calls"), "completed", None),
                    message("answer"),
                    send,
                    u("u2"),
                ],
                vec![
                    u("u1"),
                    tool(None, "error", Some("MessageAbortedError")),
                    u("u2"),
                ],
                vec![u("u1"), tool(None, "error", Some("MessageAbortedError"))],
                vec![u("u1"), bare, u("u2")],
                vec![u("u1"), tool(None, "error", Some("APIError")), u("u2")],
            ];
            for mut messages in cases {
                for (n, message) in messages.iter_mut().enumerate() {
                    message["info"]["id"] = json!(format!(
                        "{n:04}-{}",
                        message["info"]["id"].as_str().unwrap()
                    ));
                }
                for start in 1..messages.len() {
                    let mut s = template.clone();
                    s.key = format!("run-fold-{trials}");
                    s.lineage = format!("run-fold-lineage-{trials}");
                    trials += 1;
                    f.runner
                        .store
                        .write(&s.key, |tx| tx.put_session(&s, 1))
                        .unwrap();
                    let a = ingest(&f.runner.store, &s, &messages, None);
                    let source = crate::runner::compaction_source::StoredLineage::open(
                        &f.runner.store,
                        &s.key,
                        &s.lineage,
                    )
                    .unwrap();
                    let before = source.rebuild_snapshot().unwrap().into_owned();
                    let facts = f
                        .runner
                        .store
                        .snapshot(&s.key, |tx| {
                            tx.compaction_facts(&s.lineage, a.last().unwrap().ordinal + 1)
                        })
                        .unwrap();
                    ingest(&f.runner.store, &s, &[], Some(&cut(a[start].ordinal)));
                    f.runner
                        .store
                        .write(&s.key, |tx| {
                            tx.rebuild_compaction_facts(&s.lineage, a.last().unwrap().ordinal + 1)
                        })
                        .unwrap();
                    let after = crate::runner::compaction_source::StoredLineage::open(
                        &f.runner.store,
                        &s.key,
                        &s.lineage,
                    )
                    .unwrap()
                    .rebuild_snapshot()
                    .unwrap()
                    .into_owned();
                    assert_eq!(
                        after,
                        before[start..],
                        "{model} start={start} messages={messages:?}"
                    );
                    let rebuilt = f
                        .runner
                        .store
                        .snapshot(&s.key, |tx| {
                            tx.compaction_facts(&s.lineage, a.last().unwrap().ordinal + 1)
                        })
                        .unwrap();
                    assert_eq!(rebuilt, facts, "run fold changed at {model} start={start}");
                }
            }
        }
        assert_eq!(trials, 96);
    }

    #[tokio::test]
    async fn legacy_sessions_are_refused_without_changing_rows_and_new_sessions_work() {
        let (f, s) = setup().await;
        f.store
            .with_conn(|c| {
                c.execute(
                    "DELETE FROM harness_runner_window WHERE session_ref=?1",
                    [&s.key],
                )?;
                Ok(())
            })
            .unwrap();
        let snapshot = || {
            f.store
                .with_read(|c| {
                    let mut tables = Vec::new();
                    for table in [
                        "harness_runner_session",
                        "harness_runner_lineage",
                        "harness_runner_entry",
                        "harness_runner_entry_fact",
                        "harness_runner_entry_media",
                        "harness_runner_entry_part",
                        "harness_runner_run_summary",
                        "harness_runner_message_index",
                    ] {
                        let mut query = c.prepare(&format!(
                            "SELECT * FROM {table} WHERE session_ref=?1 ORDER BY 1"
                        ))?;
                        let columns = query.column_count();
                        let rows = query
                            .query_map([&s.key], |row| {
                                (0..columns)
                                    .map(|n| row.get::<_, rusqlite::types::Value>(n))
                                    .collect::<rusqlite::Result<Vec<_>>>()
                            })?
                            .collect::<rusqlite::Result<Vec<_>>>()?;
                        tables.push(rows);
                    }
                    Ok(tables)
                })
                .unwrap()
        };
        let before = snapshot();
        Store::open(f.store.clone()).unwrap();
        let refused_head = f
            .runner
            .store
            .snapshot(&s.key, |tx| tx.window_head(&s.lineage))
            .unwrap_err();
        assert!(refused_head
            .to_string()
            .contains("runner_session_predates_window_store"));
        let refused_ingest = f
            .runner
            .store
            .write(&s.key, |tx| tx.ingest_window(&s, &[], None))
            .unwrap_err();
        assert!(refused_ingest
            .to_string()
            .contains("runner_session_predates_window_store"));
        let refused = f
            .call(&owner(), "session.read", json!({}))
            .await
            .unwrap_err();
        assert_eq!(refused.code, "runner_session_predates_window_store");
        assert!(
            format!("{refused:?}").contains("runner_session_predates_window_store"),
            "{refused:?}"
        );
        assert_eq!(
            snapshot(),
            before,
            "opening or touching a legacy session changed its rows"
        );
        let mut binding = owner();
        binding.identity = crate::runner::BindIdentity::new("opencode", "new-window-session");
        f.call(&binding,"session.send",json!({"send_id":"fresh","prompt":"hello","model":{"provider":"anthropic","model":"claude-opus-5"}})).await.unwrap();
        let page = f.call(&binding, "session.read", json!({})).await.unwrap();
        assert!(!page["messages"].as_array().unwrap().is_empty());
        assert_eq!(
            snapshot(),
            before,
            "a new session modified the legacy session"
        );
        let mut other = crate::runner::tests::binding_as("not-the-owner");
        other.principal = None;
        let legacy = f.call(&other, "session.read", json!({})).await.unwrap_err();
        other.identity = crate::runner::BindIdentity::new("opencode", "missing-session");
        let absent = f.call(&other, "session.read", json!({})).await.unwrap_err();
        assert_eq!(legacy.code, absent.code);
        assert_eq!(legacy.message, absent.message);
        assert_eq!(legacy.detail, absent.detail);
    }

    #[tokio::test]
    async fn cut_first_mid_tracks_the_retained_window_not_the_native_markers() {
        let (f, s) = setup().await;
        let assigned = ingest(
            &f.runner.store,
            &s,
            &[
                message("0-before"),
                message("1-retained-tail"),
                message("2-after-summary"),
            ],
            None,
        );
        ingest(&f.runner.store, &s, &[], Some(&cut(assigned[1].ordinal)));
        let first = f
            .runner
            .store
            .snapshot(&s.key, |tx| tx.window_cut(&s.lineage))
            .unwrap()
            .unwrap();
        assert_eq!(first.first_mid, "1-retained-tail");
        assert_eq!(first.mid, "marker");
        assert_eq!(first.summary_mid, "summary");
        ingest(&f.runner.store, &s, &[message("3-next")], None);
        assert_eq!(
            f.runner
                .store
                .snapshot(&s.key, |tx| tx.window_cut(&s.lineage))
                .unwrap()
                .unwrap(),
            first
        );
        ingest(&f.runner.store, &s, &[], Some(&cut(assigned[2].ordinal)));
        let second = f
            .runner
            .store
            .snapshot(&s.key, |tx| tx.window_cut(&s.lineage))
            .unwrap()
            .unwrap();
        assert_eq!(second.first_mid, "2-after-summary");
        assert_ne!(second.first_mid, first.first_mid);
    }

    #[tokio::test]
    async fn replacing_the_first_ordinal_keeps_its_message_id() {
        use crate::compaction::source::EntrySource;
        use thalamus_runner_core::compaction::{Edit, Plan};
        let (f, s) = setup().await;
        let assigned = ingest(
            &f.runner.store,
            &s,
            &[message("0-before"), message("1-first")],
            None,
        );
        let first = assigned[1].ordinal;
        ingest(&f.runner.store, &s, &[], Some(&cut(first)));
        let source = crate::runner::compaction_source::StoredLineage::open(
            &f.runner.store,
            &s.key,
            &s.lineage,
        )
        .unwrap();
        let plan = Plan { edits: vec![Edit::ReplaceRange { from:first,to:first+1,bytes:json!([{"info":{"role":"assistant"},"parts":[{"type":"text","text":"[dropped]"}]}]).to_string() }].into() };
        let edits = source.render(&plan, None).unwrap().unwrap();
        assert!(
            matches!(&edits[0],crate::bridge::shim::Edit::Replace { messages,.. } if messages[0]["info"]["id"] == "1-first" && messages[0]["parts"][0]["messageID"] == "1-first")
        );
        let changed_id = Plan {
            edits: vec![Edit::ReplaceRange {
                from: first,
                to: first + 1,
                bytes: json!([{"info":{"id":"x","role":"assistant"},"parts":[{"type":"text","text":"replacement"}]}])
                    .to_string(),
            }]
            .into(),
        };
        assert_eq!(
            source.render(&changed_id, None).unwrap(),
            Err("replacement_mid_changed")
        );
    }

    #[tokio::test]
    async fn removing_first_mid_without_a_new_cut_is_refused() {
        use crate::compaction::source::EntrySource;
        use thalamus_runner_core::compaction::{Edit, Plan};
        let (f, s) = setup().await;
        let assigned = ingest(
            &f.runner.store,
            &s,
            &[message("0-before"), message("1-first"), message("2-next")],
            None,
        );
        let first = assigned[1].ordinal;
        ingest(&f.runner.store, &s, &[], Some(&cut(first)));
        let source = crate::runner::compaction_source::StoredLineage::open(
            &f.runner.store,
            &s.key,
            &s.lineage,
        )
        .unwrap();
        let plan = Plan {
            edits: vec![Edit::ReplaceRange {
                from: first,
                to: first + 1,
                bytes: "[]".into(),
            }]
            .into(),
        };
        assert_eq!(
            source.render(&plan, None).unwrap(),
            Err("first_mid_removed_requires_cut")
        );
        ingest(&f.runner.store, &s, &[], Some(&cut(assigned[2].ordinal)));
        let source = crate::runner::compaction_source::StoredLineage::open(
            &f.runner.store,
            &s.key,
            &s.lineage,
        )
        .unwrap();
        assert!(source.render(&plan, None).unwrap().is_ok());
    }

    #[tokio::test]
    async fn open_watch_tag_flag_uses_the_admitted_session_with_or_without_a_provider() {
        let (f, mut s) = setup().await;
        for provider in [false, true] {
            for render_tags in [false, true] {
                s.render_tags = render_tags;
                s.compaction = provider.then(|| {
                    serde_json::from_value(
                        json!({"item":{"provider":"magic-context","render_tags":render_tags}}),
                    )
                    .unwrap()
                });
                f.runner
                    .store
                    .write(&s.key, |tx| tx.put_session(&s, 1))
                    .unwrap();
                let head = f
                    .runner
                    .store
                    .snapshot(&s.key, |tx| tx.window_head(&s.lineage))
                    .unwrap();
                assert_eq!(head.render_tags, render_tags, "provider={provider}");
            }
        }
    }

    #[tokio::test]
    async fn an_entry_keeps_its_first_tag_setting_after_the_session_changes() {
        let (f, mut s) = setup().await;
        s.render_tags = true;
        f.runner
            .store
            .write(&s.key, |tx| tx.put_session(&s, 1))
            .unwrap();
        let m = message("m1");
        ingest(&f.runner.store, &s, std::slice::from_ref(&m), None);
        s.render_tags = false;
        let raw = m.to_string();
        f.runner
            .store
            .write(&s.key, |tx| {
                tx.put_session(&s, 2)?;
                tx.ingest_window(
                    &s,
                    &[WindowInput {
                        entry: NewEntry {
                            raw: &raw,
                            written_at: 99,
                            run_id: None,
                            delivered_as: None,
                            tag_rendered: false,
                        },
                        tags: &[],
                    }],
                    None,
                )?;
                assert!(!tx.window_head(&s.lineage)?.render_tags);
                assert!(tx.entry_by_mid(&s.lineage, "m1")?.unwrap().tag_rendered);
                Ok(())
            })
            .unwrap();
    }

    #[tokio::test]
    async fn message_index_has_only_identity_columns() {
        let (f, _) = setup().await;
        f.store
            .with_read(|c| {
                let names = c
                    .prepare("PRAGMA table_info(harness_runner_message_index)")?
                    .query_map([], |r| r.get::<_, String>(1))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(names, ["session_ref", "mid", "ordinal", "written_at"]);
                Ok(())
            })
            .unwrap();
    }

    #[tokio::test]
    async fn ingest_reads_only_new_rows() {
        // The step recorder is process-wide. Isolate this measurement so unrelated
        // tests cannot contribute entry reads while the cost bound is being checked.
        if std::env::var_os("THALAMUS_WINDOW_COST_CHILD").is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "runner::store::window::tests::ingest_reads_only_new_rows",
                    "--test-threads=1",
                ])
                .env("THALAMUS_WINDOW_COST_CHILD", "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let _exclusive = crate::step_cost::EXCLUSIVE.lock().await;
        let (f, s) = setup().await;
        let mids: Vec<_> = (0..20_000).map(|n| format!("seed-{n:05}")).collect();
        let raws: Vec<_> = mids.iter().map(|mid| message(mid).to_string()).collect();
        f.runner
            .store
            .write(&s.key, |tx| {
                let inputs: Vec<_> = mids
                    .iter()
                    .zip(&raws)
                    .map(|(mid, raw)| EntryInput {
                        mid,
                        raw,
                        written_at: 1,
                        role: "assistant",
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: "d",
                        entry_digest: "d",
                        run_id: None,
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    })
                    .collect();
                tx.append_entries(&s.lineage, &inputs, SourceCheckpoint::default())?;
                Ok(())
            })
            .unwrap();
        crate::step_cost::start();
        crate::step_cost::record_step(
            0,
            true,
            async {
                ingest(
                    &f.runner.store,
                    &s,
                    &[message("new-1"), message("new-2")],
                    None,
                );
            },
            |_| (200, 0),
        )
        .await;
        let steps = crate::step_cost::finish();
        assert!(
            steps[0].counters.store_rows_read <= 2 + 2,
            "{:?}",
            steps[0].counters
        );
        assert_eq!(steps[0].counters.store_rows_written, 2);
    }

    /// A message as the plugin reports it: OpenCode's reader shape, with the session id
    /// on the message and the session and message ids on every part.
    fn hosted(mid: &str, role: &str, text: &str) -> Value {
        json!({"info":{"id":mid,"sessionID":"ses_hosted","role":role,"time":{"created":1,"completed":2},"finish":"stop"},
               "parts":[{"id":format!("part-{mid}"),"sessionID":"ses_hosted","messageID":mid,"type":"text","text":text}]})
    }

    /// The lineage's entries as served, or the refusal the runner answers a read with.
    fn page(store: &Store, session: &SessionRecord) -> Result<Vec<Value>, crate::runner::Refusal> {
        let page = store
            .snapshot(&session.key, |tx| {
                tx.entry_page(
                    &session.lineage,
                    super::super::entries::PageFrom::Range(0),
                    50,
                    usize::MAX,
                )
            })
            .map_err(crate::runner::Refusal::from)?;
        Ok(page
            .entries
            .iter()
            .map(|entry| serde_json::from_str(&entry.raw).unwrap())
            .collect())
    }

    fn held_bodies(store: &Store, session: &SessionRecord) -> Vec<(String, bool)> {
        store
            .snapshot(&session.key, |tx| {
                tx.tx
                    .prepare("SELECT mid, raw IS NOT NULL FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 ORDER BY ordinal")?
                    .query_map(params![session.key, session.lineage], |r| Ok((r.get(0)?, r.get(1)?)))?
                    .collect()
            })
            .unwrap()
    }

    #[tokio::test]
    async fn a_hosted_message_is_read_back_from_the_harness_and_checked_against_its_digest() {
        let (f, s) = setup().await;
        let dir = tempfile::tempdir().unwrap();
        let user = hosted("m-user", "user", "hello");
        let reply = hosted("m-reply", "assistant", "hi");
        let (database, harness) = super::super::harness_content::test_database(
            dir.path(),
            "ses_hosted",
            &[user.clone(), reply.clone()],
        );
        let locator = super::super::harness_content::ContentLocator::Opencode {
            database,
            session: "ses_hosted".into(),
        };
        f.runner
            .store
            .write(&s.key, |tx| tx.put_content_locator(&locator))
            .unwrap();
        ingest(&f.runner.store, &s, &[user.clone(), reply.clone()], None);
        // The runner keeps index rows only: the harness holds both bodies.
        assert_eq!(
            held_bodies(&f.runner.store, &s),
            vec![("m-user".into(), false), ("m-reply".into(), false)]
        );
        assert_eq!(
            page(&f.runner.store, &s).unwrap(),
            vec![user.clone(), reply.clone()]
        );

        // OpenCode adds the turn's changed files to the user message when the turn ends.
        // That member is on the strip list, so the served message doesn't change.
        harness
            .execute("UPDATE message SET data=json_set(data,'$.summary',json('{\"diffs\":[]}')) WHERE id='m-user'", [])
            .unwrap();
        assert_eq!(page(&f.runner.store, &s).unwrap(), vec![user, reply]);

        // Any other change to a numbered message is refused, never served under its id.
        harness
            .execute(
                "UPDATE part SET data=json_set(data,'$.text','edited') WHERE message_id='m-reply'",
                [],
            )
            .unwrap();
        // The refusal names the message and nothing else (no digests).
        let refused = page(&f.runner.store, &s).unwrap_err();
        assert_eq!(refused.code, "served_bytes_changed", "{refused:?}");
        assert_eq!(refused.detail, Some(json!({"mid": "m-reply"})));
    }

    /// A call in a numbered message keeps no arguments in its record: they are rebuilt
    /// from that message in the harness's store, digest-checked, by the call's
    /// position. A message the harness no longer holds rebuilds to nothing, which
    /// `run.tool_calls` refuses by name.
    #[tokio::test]
    async fn a_numbered_call_keeps_no_arguments_and_rebuilds_them_from_the_harness() {
        let (f, s) = setup().await;
        let dir = tempfile::tempdir().unwrap();
        let user = hosted("m-user", "user", "list files");
        let mut reply = hosted("m-tool", "assistant", "");
        reply["parts"] = json!([{"id":"part-call","sessionID":"ses_hosted","messageID":"m-tool","type":"tool",
            "tool":"bash","callID":"call-1","state":{"status":"completed","input":{"command":"ls"},"output":"a b"}}]);
        let (database, harness) = super::super::harness_content::test_database(
            dir.path(),
            "ses_hosted",
            &[user.clone(), reply.clone()],
        );
        let locator = super::super::harness_content::ContentLocator::Opencode {
            database,
            session: "ses_hosted".into(),
        };
        f.runner
            .store
            .write(&s.key, |tx| tx.put_content_locator(&locator))
            .unwrap();
        ingest(&f.runner.store, &s, &[user, reply], None);
        let call = cortexkit_role_llm_runner::tool_calls::RunToolCall::new(
            "call-1",
            "bash",
            json!({"command":"ls"}),
            "succeeded",
            1,
        )
        .with_position(0);
        let stored: Value = f
            .runner
            .store
            .write(&s.key, |tx| {
                tx.upsert_call("run-x", "m-tool", &call)?;
                tx.tx.query_row(
                    "SELECT record FROM harness_runner_call WHERE session_ref=?1 AND run_id='run-x'",
                    params![s.key],
                    |row| row.get::<_, String>(0),
                )
            })
            .map(|raw| serde_json::from_str(&raw).unwrap())
            .unwrap();
        assert_eq!(stored["args"], Value::Null, "{stored}");
        let codec = super::super::entry_codec::for_session(&s).unwrap();
        let rebuilt = |store: &Store| {
            store
                .snapshot(&s.key, |tx| tx.call_messages(&s.lineage, &["m-tool"]))
                .unwrap()
                .remove("m-tool")
                .unwrap()
        };
        let message = rebuilt(&f.runner.store).expect("the harness holds the call's message");
        assert_eq!(
            codec.tool_call_at(&message, 0).unwrap().input,
            json!({"command":"ls"})
        );

        // Records an older build wrote still hold their arguments. Those the harness holds
        // the same way are released; one that differs is kept.
        f.runner
            .store
            .write(&s.key, |tx| {
                for (run, args) in [("run-old", json!({"command":"ls"})), ("run-other", json!({"command":"rm"}))] {
                    let record = json!({"tool_call_id":"call-1","name":"bash","args":args,
                        "outcome":"succeeded","ordinal":1,"position":0});
                    tx.tx.execute(
                        "INSERT INTO harness_runner_call(session_ref,run_id,slot,native_mid,position,tool_call_id,outcome,record) VALUES (?1,?2,0,'m-tool',0,'call-1','succeeded',?3)",
                        params![s.key, run, record.to_string()],
                    )?;
                }
                Ok(())
            })
            .unwrap();
        let batch = f
            .runner
            .store
            .write(&s.key, |tx| tx.release_call_args(codec, None, 256))
            .unwrap();
        assert_eq!((batch.released, batch.kept, batch.next), (1, 1, None));
        let held: Vec<(String, bool)> = f
            .runner
            .store
            .snapshot(&s.key, |tx| {
                tx.tx
                    .prepare("SELECT run_id, json_type(record,'$.args')='null' FROM harness_runner_call WHERE session_ref=?1 AND run_id IN ('run-old','run-other') ORDER BY run_id")?
                    .query_map(params![s.key], |r| Ok((r.get(0)?, r.get(1)?)))?
                    .collect()
            })
            .unwrap();
        assert_eq!(
            held,
            vec![("run-old".into(), true), ("run-other".into(), false)]
        );

        harness
            .execute("DELETE FROM part WHERE message_id='m-tool'", [])
            .unwrap();
        harness
            .execute("DELETE FROM message WHERE id='m-tool'", [])
            .unwrap();
        assert!(
            rebuilt(&f.runner.store).is_none(),
            "a deleted message still rebuilt"
        );
    }

    #[tokio::test]
    async fn held_bodies_the_harness_stores_the_same_way_are_released() {
        let (f, s) = setup().await;
        // Taken in before the session's harness store was known: the runner holds them.
        let user = hosted("m-user", "user", "hello");
        let reply = hosted("m-reply", "assistant", "hi");
        ingest(&f.runner.store, &s, &[user.clone(), reply.clone()], None);
        assert_eq!(
            held_bodies(&f.runner.store, &s),
            vec![("m-user".into(), true), ("m-reply".into(), true)]
        );
        // An older build stored and served the user message with the summary OpenCode
        // had already added when it was taken in.
        let mut served = user.clone();
        served["info"]["summary"] = json!({"diffs": []});
        f.runner
            .store
            .write(&s.key, |tx| {
                tx.tx.execute(
                    "UPDATE harness_runner_entry SET raw=?3, raw_bytes=?4, entry_digest=?5 WHERE session_ref=?1 AND mid=?2",
                    params![s.key, "m-user", served.to_string(), served.to_string().len(), super::super::transcript::digest(&served)],
                )
            })
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let (database, _harness) = super::super::harness_content::test_database(
            dir.path(),
            "ses_hosted",
            &[served.clone(), reply.clone()],
        );
        let locator = super::super::harness_content::ContentLocator::Opencode {
            database,
            session: "ses_hosted".into(),
        };
        let codec =
            super::super::entry_codec::for_profile(crate::compaction::SERIALIZER_PROFILE).unwrap();
        let batch = f
            .runner
            .store
            .write(&s.key, |tx| {
                tx.put_content_locator(&locator)?;
                tx.release_held(codec, None, 256)
            })
            .unwrap();
        // The user message was served with its summary, so its body stays held: OpenCode
        // may still rewrite the summary, and the digest can't restore it. The fixture's
        // first send also stored a message this stand-in database doesn't hold.
        assert_eq!(
            batch,
            super::super::entries::Released {
                next: None,
                released: 1,
                kept: 2
            }
        );
        assert_eq!(
            held_bodies(&f.runner.store, &s),
            vec![("m-user".into(), true), ("m-reply".into(), false)]
        );
        assert_eq!(page(&f.runner.store, &s).unwrap(), vec![served, reply]);
    }
}
