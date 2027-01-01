//! The retained transcript and its lifetime, content-free message identity index.
//! An intake retry on the same line does not replace an existing entry with the
//! host's later copy. A body fetched from the host must match the entry's stored
//! digest. Reply cleanup can deliberately change the served body and its digest.
use super::{params, transcript::NewEntry, OptionalExtension, Tx};
use crate::runner::SessionRecord;
use crate::sqlite_integer::{optional_sql_i64, read_u64, sql_i64};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// The lifetime index rows [`Tx::forget_numbers_off_line`] forgets, as a condition on
/// `harness_runner_message_index`: `?1` the session, `?2` its line, `?3` the first
/// number of that line's retained window.
pub(crate) const NUMBERS_OFF_LINE: &str = "session_ref=?1 AND ordinal>=?3
             AND NOT EXISTS(SELECT 1 FROM harness_runner_entry e WHERE e.session_ref=?1
                 AND e.lineage=?2 AND e.mid=harness_runner_message_index.mid)";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenderedTag {
    pub part_id: String,
    pub n: u64,
}

pub struct WindowInput<'a> {
    pub entry: NewEntry<'a>,
    pub tags: &'a [RenderedTag],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Assigned {
    pub mid: String,
    pub ordinal: u64,
    pub written_at: u64,
}

/// The native marker messages are host-only; the shim removes both before applying
/// the ordinal view. `first_ordinal` is the first retained runner entry, not a marker.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowCut {
    pub first_ordinal: u64,
    pub mid: String,
    pub summary_mid: String,
    pub first_mid: String,
    pub digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub marker_written_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<CutHead>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CutHead {
    pub mid: String,
    pub digest: String,
    pub written_at: u64,
    pub lineage: String,
    pub through_ordinal: u64,
    pub checkpoint: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct WindowHead {
    pub first_ordinal: u64,
    pub cut: Option<WindowCut>,
    pub render_tags: bool,
}

pub(super) fn last_assistant_of_run_sql() -> String {
    format!(
        "SELECT {} FROM harness_runner_entry INDEXED BY harness_runner_entry_run \
         WHERE session_ref=?1 AND lineage=?2 AND run_id=?3 AND role='assistant' \
         ORDER BY ordinal DESC LIMIT 1",
        super::entries::COLUMNS
    )
}

impl Tx<'_> {
    /// The newest assistant entry of `run`, as its index row: its body is there only when
    /// the runner holds it, and the caller reads the rest back from the harness after its
    /// transaction. The run index reads only that run's entries; left to itself SQLite
    /// walks the history line back from its newest entry, which reads the whole line for
    /// a run that has no assistant entry yet.
    pub(crate) fn last_assistant_index_of_run(
        &self,
        lineage: &str,
        run: &str,
    ) -> rusqlite::Result<Option<super::entries::Entry>> {
        self.tx
            .query_row(
                &last_assistant_of_run_sql(),
                params![self.session_ref, lineage, run],
                super::entries::extract,
            )
            .optional()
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
        self.tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM harness_runner_session s WHERE s.session_ref=?1 AND json_extract(s.record,'$.expired_at') IS NULL AND NOT EXISTS(SELECT 1 FROM harness_runner_window w WHERE w.session_ref=s.session_ref AND w.lineage=json_extract(s.record,'$.lineage')))")?.query_row([self.session_ref], |r| r.get(0))
    }
    pub(crate) fn has_window_on(&self, lineage: &str) -> rusqlite::Result<bool> {
        self.tx.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_window WHERE session_ref=?1 AND lineage=?2)",
            rusqlite::params![self.session_ref, lineage], |row| row.get(0))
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
        let installed: bool = self.tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='harness_runner_window')")?.query_row([], |r| r.get(0))?;
        if !installed {
            return Ok(0);
        }
        Ok(self.tx.prepare_cached("SELECT first_ordinal FROM harness_runner_window WHERE session_ref=?1 AND lineage=?2")?.query_row(params![self.session_ref,lineage], |r| read_u64(r, 0)).optional()?.unwrap_or(1))
    }

    /// The last message a harness switch left behind in sealed files, when this session was
    /// created by such a switch (`Views::border`).
    pub(crate) fn border(
        &self,
    ) -> rusqlite::Result<Option<thalamus_harness_archive::SealedThrough>> {
        let raw: Option<String> = self
            .tx
            .prepare_cached(
                "SELECT json_extract(views,'$.border') FROM runner_compaction_session
                 WHERE session_ref=?1 AND json_valid(views)",
            )?
            .query_row([self.session_ref], |row| row.get(0))
            .optional()?
            .flatten();
        raw.map(|raw| {
            serde_json::from_str(&raw)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
        })
        .transpose()
    }

    /// Let the still empty line `lineage` start after the session's border. Without this, a
    /// destination that loses all its messages to an undo would count from 1 again, and new
    /// messages would take numbers that sealed ones already have.
    pub(super) fn start_after_border(&self, lineage: &str) -> rusqlite::Result<()> {
        let Some(border) = self.border()? else {
            return Ok(());
        };
        let first = sql_i64(border.ordinal + 1)?;
        self.tx.execute(
            "UPDATE harness_runner_lineage SET entry_count=?3 WHERE session_ref=?1 AND lineage=?2",
            params![self.session_ref, lineage, first],
        )?;
        self.tx.execute(
            "UPDATE harness_runner_window SET first_ordinal=?3 WHERE session_ref=?1 AND lineage=?2",
            params![self.session_ref, lineage, first],
        )?;
        Ok(())
    }

    pub(crate) fn window_len(&self, lineage: &str) -> rusqlite::Result<u64> {
        self.tx
            .prepare_cached(
                "SELECT row_count FROM harness_runner_window WHERE session_ref=?1 AND lineage=?2",
            )?
            .query_row(params![self.session_ref, lineage], |row| read_u64(row, 0))
    }

    /// Which of `names` are ids of the messages of history line `lineage`, each with its
    /// ordinal. The messages before the line's window have their numbers only in the index,
    /// which can also still hold numbers of messages that the line lost.
    pub(crate) fn ordinals_on_line(
        &self,
        lineage: &str,
        names: &[String],
    ) -> rusqlite::Result<Vec<(String, u64)>> {
        let first = self.window_first(lineage)?;
        self.tx
            .prepare_cached(
                "SELECT i.mid,i.ordinal FROM json_each(?3) requested
                 CROSS JOIN harness_runner_message_index i
                 WHERE i.session_ref=?1 AND i.mid=requested.value AND (i.ordinal<?4 OR EXISTS(
                     SELECT 1 FROM harness_runner_entry e
                     WHERE e.session_ref=?1 AND e.lineage=?2 AND e.mid=i.mid))",
            )?
            .query_map(
                params![
                    self.session_ref,
                    lineage,
                    super::encode(&names)?,
                    crate::sqlite_integer::sql_i64(first)?
                ],
                |row| Ok((row.get(0)?, read_u64(row, 1)?)),
            )?
            .collect()
    }

    pub fn message_assignment(&self, mid: &str) -> rusqlite::Result<Option<Assigned>> {
        self.tx.prepare_cached("SELECT ordinal,written_at FROM harness_runner_message_index WHERE session_ref=?1 AND mid=?2")?.query_row(params![self.session_ref,mid], |r| Ok(Assigned { mid: mid.to_owned(), ordinal: read_u64(r, 0)?, written_at: read_u64(r, 1)? })).optional()
    }

    /// `mid`'s number when it names an entry of `lineage`: the line holds an entry with
    /// that id, or the number is below the line's retained window, where a compaction cut
    /// removed the entry but the lifetime index keeps its number ([`Self::advance_window`]).
    ///
    /// The index has one row per message for the session's whole life, and a session that
    /// moved to a new line may have left that row behind with an entry the move removed.
    /// A message whose number belongs to no entry of `lineage` is not stored there, so a
    /// host that sends the same id again (Claude Code's ids are content hashes, so a prompt
    /// re-sent after a dropped turn comes back under its old id) gets it stored as a new
    /// entry. The removed entry's number no longer names anything on the current line, so
    /// the index then points at the new entry (llm-runner §4.2, §4.5).
    pub(crate) fn line_assignment(
        &self,
        lineage: &str,
        mid: &str,
    ) -> rusqlite::Result<Option<Assigned>> {
        let Some(assigned) = self.message_assignment(mid)? else {
            return Ok(None);
        };
        if let Some(ordinal) = self.entry_ordinal(lineage, mid)? {
            return Ok(Some(Assigned {
                ordinal,
                ..assigned
            }));
        }
        Ok((assigned.ordinal < self.window_first(lineage)?).then_some(assigned))
    }

    /// After a copy to `lineage`, forget lifetime numbers at or above its retained
    /// window's first ordinal when the line has no entry for their message. This also
    /// sweeps absent messages' assignments inside the copied prefix; an in-place cut
    /// only forgets numbers from its new end on, without inspecting that prefix
    /// ([`Self::truncate_line`]). Numbers below the window stay because compaction removed
    /// their entries from the window, not from history. Forgetting resets numbering and
    /// fresh-turn classification, not all attribution: a prefix-rewrite batch in this
    /// same write can restore its removed entry's run, write time and delivery from the
    /// plan. Later batches use ordinary owner/receipt attribution rather than that plan.
    /// The copy's
    /// sweep does one indexed entry lookup per lifetime-index row from the window's
    /// first number on, including rows for kept entries and for absent messages.
    pub(crate) fn forget_numbers_off_line(&self, lineage: &str) -> rusqlite::Result<()> {
        let first = self.window_first(lineage)?;
        self.tx.execute(
            &format!("DELETE FROM harness_runner_message_index WHERE {NUMBERS_OFF_LINE}"),
            params![self.session_ref, lineage, sql_i64(first)?],
        )?;
        // The part numbers of the messages the line no longer holds where they stood go
        // too (`message_numbers`); those below the retained window stay, as the index's do.
        self.tx.execute(
            "DELETE FROM harness_runner_message_numbers WHERE session_ref=?1 AND ordinal>=?3
             AND NOT EXISTS(SELECT 1 FROM harness_runner_entry e WHERE e.session_ref=?1
                 AND e.lineage=?2 AND e.ordinal=harness_runner_message_numbers.ordinal
                 AND e.mid=harness_runner_message_numbers.mid)",
            params![self.session_ref, lineage, sql_i64(first)?],
        )?;
        Ok(())
    }

    pub(crate) fn page_ordinals(
        &self,
        lineage: &str,
        from: Option<u64>,
        limit: usize,
        excluded: &std::collections::BTreeSet<String>,
    ) -> rusqlite::Result<Vec<u64>> {
        let order = if from.is_some() { "ASC" } else { "DESC" };
        let excluded = json!(excluded).to_string();
        self.tx.prepare(&format!("SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?3 AND mid NOT IN (SELECT value FROM json_each(?5)) ORDER BY ordinal {order} LIMIT ?4"))?.query_map(params![self.session_ref,lineage,sql_i64(from.unwrap_or(0))?,sql_i64(limit)?,excluded], |row| read_u64(row, 0))?.collect()
    }

    /// How many of the messages `ordinals`, which are all different, the chat shows.
    pub(crate) fn shown_ordinals(
        &self,
        lineage: &str,
        ordinals: &[u64],
        excluded: &std::collections::BTreeSet<String>,
    ) -> rusqlite::Result<usize> {
        let mut query = self.tx.prepare_cached(
            "SELECT mid FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
        )?;
        let mut shown = 0;
        for ordinal in ordinals {
            let mid: Option<String> = query
                .query_row(
                    params![self.session_ref, lineage, sql_i64(*ordinal)?],
                    |row| row.get(0),
                )
                .optional()?;
            shown += usize::from(mid.is_some_and(|mid| !excluded.contains(&mid)));
        }
        Ok(shown)
    }

    pub(crate) fn window_cut(&self, lineage: &str) -> rusqlite::Result<Option<WindowCut>> {
        let raw: Option<String> = self
            .tx
            .prepare_cached(
                "SELECT cut FROM harness_runner_window WHERE session_ref=?1 AND lineage=?2",
            )?
            .query_row(params![self.session_ref, lineage], |r| r.get(0))
            .optional()?
            .flatten();
        raw.map(|raw| {
            serde_json::from_str(&raw)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
        })
        .transpose()
    }

    pub fn set_window_cut(&self, lineage: &str, cut: Option<&WindowCut>) -> rusqlite::Result<()> {
        let encoded = cut
            .map(serde_json::to_string)
            .transpose()
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        self.tx.execute("UPDATE harness_runner_window SET cut=?3, first_ordinal=COALESCE(?4, first_ordinal) WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,lineage,encoded,optional_sql_i64(cut.map(|cut| cut.first_ordinal))?])?;
        if let Some(cut) = cut {
            if self.window_len(lineage)? == 0 {
                self.tx.execute("UPDATE harness_runner_lineage SET entry_count=?3,projection_through=?3,last_mid=NULL,last_assistant_ordinal=NULL,latest_attributed_run=NULL,host_count=0 WHERE session_ref=?1 AND lineage=?2",params![self.session_ref,lineage,sql_i64(cut.first_ordinal)?])?;
            }
        }
        Ok(())
    }

    /// Ingest a batch in the caller's session transaction. Assignment acknowledgements
    /// include retries, even when a cut already discarded their content. No entry body
    /// is reread to recognize an id; the index remains authoritative after a cut.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn ingest_window(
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

    pub fn ingest_decoded_window(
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
        let mut messages = Vec::with_capacity(inputs.len());
        for (input, entry) in inputs.iter().zip(decoded) {
            let mid = entry
                .mid
                .filter(|mid| !mid.is_empty())
                .ok_or(rusqlite::Error::InvalidQuery)?
                .to_owned();
            messages.push((mid, entry, input));
        }
        // The messages are stored one by one, and each takes the sends whose words it holds.
        let mids: Vec<&str> = messages.iter().map(|(mid, _, _)| mid.as_str()).collect();
        self.keep_sends_of(&mids);
        for (mid, entry, input) in &messages {
            let mid = mid.as_str();
            // A message the line holds already: a retry, or a host resending its history.
            // One whose number belongs to an entry another line removed is stored again.
            if let Some(existing) = self.line_assignment(lineage, mid)? {
                assigned.push(existing);
                continue;
            }
            self.insert_entry(session, entry, input.entry)?;
            for tag in input.tags {
                self.tx.prepare_cached("INSERT INTO harness_runner_window_tag(session_ref,lineage,mid,part_id,n) VALUES (?1,?2,?3,?4,?5)")?.execute(params![self.session_ref,lineage,mid,tag.part_id,sql_i64(tag.n)?])?;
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

    /// Record the cut and reclaim its prefix in the same transaction. The lifetime message
    /// index (`harness_runner_message_index`) is deliberately untouched, so a message cut
    /// out of the window keeps its ordinal.
    pub fn advance_window(&self, lineage: &str, cut: &WindowCut) -> rusqlite::Result<()> {
        let head = self.window_head(lineage)?;
        if head.cut.as_ref() == Some(cut) {
            return Ok(());
        }
        let first = head.first_ordinal;
        let end = self.entry_catalog(lineage)?.end;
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
        self.tx.execute("INSERT INTO harness_runner_window(session_ref,lineage,first_ordinal,cut) VALUES (?1,?2,?3,?4) ON CONFLICT(session_ref,lineage) DO UPDATE SET first_ordinal=excluded.first_ordinal,cut=excluded.cut", params![self.session_ref,lineage,sql_i64(cut.first_ordinal)?,encoded])?;
        self.tx.execute(
            "DELETE FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal<?3",
            params![self.session_ref, lineage, sql_i64(cut.first_ordinal)?],
        )?;
        self.tx.execute("UPDATE harness_runner_window SET row_count=(SELECT COUNT(*) FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2) WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,lineage])?;
        self.tx.execute("DELETE FROM harness_runner_entry_media WHERE session_ref=?1 AND lineage=?2 AND ordinal<?3", params![self.session_ref,lineage,sql_i64(cut.first_ordinal)?])?;
        self.tx.execute("DELETE FROM harness_runner_media WHERE session_ref=?1 AND lineage=?2 AND NOT EXISTS(SELECT 1 FROM harness_runner_entry e WHERE e.session_ref=?1 AND e.lineage=?2 AND e.mid=harness_runner_media.mid)", params![self.session_ref,lineage])?;
        self.tx.execute("DELETE FROM harness_runner_entry_part WHERE session_ref=?1 AND lineage=?2 AND NOT EXISTS(SELECT 1 FROM harness_runner_entry e WHERE e.session_ref=?1 AND e.lineage=?2 AND e.mid=harness_runner_entry_part.mid)", params![self.session_ref,lineage])?;
        self.tx.execute("DELETE FROM harness_runner_window_tag WHERE session_ref=?1 AND lineage=?2 AND NOT EXISTS(SELECT 1 FROM harness_runner_entry e WHERE e.session_ref=?1 AND e.lineage=?2 AND e.mid=harness_runner_window_tag.mid)", params![self.session_ref,lineage])?;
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
        crate::runner::store::retention_fence::activate(self.tx, self.session_ref)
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
        self.change_session_record(self.session_ref, "UPDATE harness_runner_session SET record=json_set(record,'$.render_seq',?2) WHERE session_ref=?1", &[&sql_i64(next)?])?;
        Ok(next)
    }

    pub fn transport(&self) -> rusqlite::Result<(u64, Value)> {
        let (seq, state) = self.transport_shared()?;
        Ok((seq, std::rc::Rc::unwrap_or_clone(state)))
    }

    /// [`Self::transport`] without a copy of the state. The row can hold an entry for each
    /// reply whose display hasn't ended yet, thousands in a long intake, and a write reads
    /// it for each message it stores, so a transaction decodes each stored version once.
    pub(in crate::runner) fn transport_shared(
        &self,
    ) -> rusqlite::Result<(u64, std::rc::Rc<Value>)> {
        // Every write of the row goes through `put_transport`, which raises its sequence
        // number and forgets the decoded state; a row deleted with its session answers none.
        let decoded = self.transport.borrow().clone();
        if let Some((seq, state)) = decoded {
            if self.transport_seq()? == Some(seq) {
                return Ok((seq, state));
            }
        }
        let stored = self
            .tx
            .prepare_cached(
                "SELECT seq,record FROM harness_runner_window_transport WHERE session_ref=?1",
            )?
            .query_row([self.session_ref], |row| {
                Ok((read_u64(row, 0)?, row.get::<_, String>(1)?))
            })
            .optional()?;
        let Some((seq, raw)) = stored else {
            return Ok((0, json!({}).into()));
        };
        #[cfg(any(test, feature = "test-seams"))]
        crate::runner::tests_sweep_cost::decoded("window transport", raw.len());
        let state: std::rc::Rc<Value> = serde_json::from_str::<Value>(&raw)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?
            .into();
        self.transport.replace(Some((seq, state.clone())));
        Ok((seq, state))
    }

    /// The sequence number [`Self::put_transport`] raises with each change of the state, or
    /// `None` when the session has none stored. It reads nothing of the state.
    pub(in crate::runner) fn transport_seq(&self) -> rusqlite::Result<Option<u64>> {
        self.tx
            .prepare_cached("SELECT seq FROM harness_runner_window_transport WHERE session_ref=?1")?
            .query_row([self.session_ref], |row| read_u64(row, 0))
            .optional()
    }

    pub fn put_transport(&self, value: &Value) -> rusqlite::Result<u64> {
        if value.get("view").is_some() {
            return Err(rusqlite::Error::InvalidQuery);
        }
        let (seq, prior) = self.transport_shared()?;
        if *prior == *value {
            return Ok(seq);
        }
        self.transport.replace(None);
        let seq = seq.checked_add(1).ok_or(rusqlite::Error::InvalidQuery)?;
        self.tx.prepare_cached("INSERT INTO harness_runner_window_transport(session_ref,seq,record) VALUES (?1,?2,?3) ON CONFLICT(session_ref) DO UPDATE SET seq=excluded.seq,record=excluded.record")?
            .execute(params![self.session_ref, sql_i64(seq)?, value.to_string()],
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
                        read_u64(row, 1)?,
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
        self.tx.execute("INSERT INTO harness_runner_window_view(session_ref,lineage,seq,record) VALUES (?1,?2,?3,?4) ON CONFLICT(session_ref) DO UPDATE SET lineage=excluded.lineage,seq=excluded.seq,record=excluded.record",params![self.session_ref,lineage,sql_i64(seq)?,raw])?;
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
        #[cfg(any(test, feature = "test-seams"))]
        super::records::view_encoded(view.to_string().len());
        Ok(Some(view))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::stand_in::{fixture, owner, Fixture};
    use serde_json::json;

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

    #[tokio::test]
    async fn open_watch_tag_flag_uses_the_admitted_session_with_or_without_a_provider() {
        let (f, mut s) = setup().await;
        for provider in [false, true] {
            for render_tags in [false, true] {
                s.render_tags = render_tags;
                s.compaction = provider.then(|| {
                    serde_json::from_value(json!({"provider":"magic-context","preset":"head"}))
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
}
