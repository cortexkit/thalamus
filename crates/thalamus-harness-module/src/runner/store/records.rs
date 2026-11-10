//! Bounded live metadata reads and independently updated call records. Explicit
//! run readers may hydrate a run's history; model-step observation never does.
use super::{decode, encode, params, OptionalExtension, Tx};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};

/// How many of a session's newest events [`Tx::controls_start`] looks through. The
/// message it looks for is the one a run is writing now, whose controls are a few per
/// call, so they lie far nearer the head than this. The bound keeps a live attach from
/// reading a long session's whole log when the start isn't there (one older than the
/// events kept, say).
const STEP_START_SCAN: i64 = 10_000;

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Send = 0,
    Run = 1,
    Call = 2,
}

/// What the runner keeps beside a user message from the send that wrote it, never inside
/// the message: who sent it, the caller's own key for that send, the caller's own id for
/// the message and its display marks.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct SendFacts {
    pub sender: Option<String>,
    /// The `send_id` the sender gave the send (llm-runner `send_ids`), the same value a
    /// notice of that send names.
    pub send_id: Option<String>,
    pub client_message_id: Option<String>,
    pub marks: cortexkit_role_llm_runner::message_marks::MessageMarks,
    /// The text the send's delivery handed the host.
    pub text: Option<String>,
    /// How the send was delivered once it landed (`turn`, `step` or `unknown`), when it
    /// has.
    pub delivered_as: Option<String>,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Cost {
    /// Array order is send, run, call.
    pub decoded: [u64; 3],
    pub encoded: [u64; 3],
    pub written: [u64; 3],
    pub view_decoded_bytes: u64,
    pub view_encoded_bytes: u64,
}
#[cfg(test)]
thread_local! { static COST: std::cell::Cell<Cost> = const { std::cell::Cell::new(Cost { decoded:[0;3],encoded:[0;3],written:[0;3],view_decoded_bytes:0,view_encoded_bytes:0 }) }; }
#[cfg(test)]
pub(crate) fn take_cost() -> Cost {
    COST.replace(Cost::default())
}

pub(super) fn decoded(kind: Kind) {
    #[cfg(test)]
    {
        COST.with(|cell| {
            let mut cost = cell.get();
            cost.decoded[kind as usize] += 1;
            cell.set(cost);
        });
        crate::step_cost::add(|cost| cost.metadata_decoded[kind as usize] += 1);
    }
    #[cfg(not(test))]
    let _ = kind;
}
pub(super) fn encoded(kind: Kind) {
    #[cfg(test)]
    {
        COST.with(|cell| {
            let mut cost = cell.get();
            cost.encoded[kind as usize] += 1;
            cell.set(cost);
        });
        crate::step_cost::add(|cost| cost.metadata_encoded[kind as usize] += 1);
    }
    #[cfg(not(test))]
    let _ = kind;
}
pub(super) fn written(kind: Kind) {
    #[cfg(test)]
    {
        COST.with(|cell| {
            let mut cost = cell.get();
            cost.written[kind as usize] += 1;
            cell.set(cost);
        });
        crate::step_cost::add(|cost| cost.metadata_written[kind as usize] += 1);
    }
    #[cfg(not(test))]
    let _ = kind;
}
fn parse<T: DeserializeOwned>(raw: &str, kind: Kind) -> rusqlite::Result<T> {
    decoded(kind);
    decode(raw)
}

pub(super) fn view_decoded(bytes: usize) {
    #[cfg(test)]
    {
        COST.with(|cell| {
            let mut cost = cell.get();
            cost.view_decoded_bytes += bytes as u64;
            cell.set(cost);
        });
        crate::step_cost::add(|cost| cost.view_decoded_bytes += bytes as u64);
    }
    #[cfg(not(test))]
    let _ = bytes;
}
pub(super) fn view_encoded(bytes: usize) {
    #[cfg(test)]
    {
        COST.with(|cell| {
            let mut cost = cell.get();
            cost.view_encoded_bytes += bytes as u64;
            cell.set(cost);
        });
        crate::step_cost::add(|cost| cost.view_encoded_bytes += bytes as u64);
    }
    #[cfg(not(test))]
    let _ = bytes;
}

/// [`Tx::message_send_facts`]'s query: the send behind the delivery that wrote `?2`,
/// found from that delivery, as [`DELIVERED_MESSAGE`] is. Driven from the sends instead,
/// it reads every send of the session for each message.
pub(crate) const MESSAGE_SEND_FACTS: &str = "SELECT COALESCE(json_extract(s.record,'$.sender'),json_extract(s.record,'$.ordered.sender')), \
     json_extract(s.record,'$.client_message_id'), json_extract(s.record,'$.marks'), \
     json_extract(s.record,'$.send_id'), json_extract(d.receipt,'$.request.text'), \
     json_extract(s.record,'$.delivered.as') \
     FROM harness_delivery d INDEXED BY harness_delivery_message \
     CROSS JOIN harness_runner_send s INDEXED BY harness_runner_send_delivery \
     WHERE json_extract(d.receipt,'$.host_metadata.message_id')=?2 \
     AND s.session_ref=?1 AND json_extract(s.record,'$.delivery_id')=+d.id LIMIT 1";

/// [`Tx::delivery_awaiting_binding`]'s query: from the deliveries handed to a host and
/// not yet settled, which are few at any time, to their sends in this session.
pub(crate) const DELIVERY_AWAITING_BINDING: &str = "SELECT EXISTS(SELECT 1 \
     FROM harness_delivery d INDEXED BY harness_delivery_handed \
     CROSS JOIN harness_runner_send s INDEXED BY harness_runner_send_delivery \
     WHERE d.state='handed_to_host' \
     AND json_extract(d.receipt,'$.host_metadata.message_id') IS NULL \
     AND s.session_ref=?1 AND json_extract(s.record,'$.delivery_id')=+d.id)";

/// [`Tx::delivered_messages`]'s query for one message. `CROSS JOIN` keeps the delivery as
/// the outer loop: the other order walks every send of the session. `+d.id` drops the
/// column's text affinity, without which SQLite can't match the send index's expression
/// and reads every send of the session for each delivery. The fifth column is the send's
/// `notice` mark, counted only on a record that says it counts (`notice_maps`): a record
/// written before that field existed reads as unmarked, so its message maps as it did.
/// The last is the send's `speaks_for` mark as stored (JSON), on every record that has
/// one, however old: the mark has been kept since sends could carry it.
pub(crate) const DELIVERED_MESSAGE: &str =
    "SELECT json_extract(d.receipt,'$.host_metadata.message_id'), \
     COALESCE(json_extract(s.record,'$.sender'),json_extract(s.record,'$.ordered.sender')), \
     json_extract(s.record,'$.ordered.template'), \
     COALESCE(json_extract(s.record,'$.marks.keep'),0), \
     COALESCE(json_extract(s.record,'$.marks.notice'),0) \
     AND COALESCE(json_extract(s.record,'$.notice_maps'),0), \
     json_extract(s.record,'$.marks.speaks_for') \
     FROM harness_delivery d INDEXED BY harness_delivery_message \
     CROSS JOIN harness_runner_send s INDEXED BY harness_runner_send_delivery \
     WHERE json_extract(d.receipt,'$.host_metadata.message_id')=?2 \
     AND s.session_ref=?1 AND json_extract(s.record,'$.delivery_id')=+d.id";

/// [`Tx::newest_run_summary`]'s query, walking the session's runs by `seq` from the
/// newest down and stopping at the first one that matches.
pub(crate) const NEWEST_RUN_SUMMARY: &str = "SELECT seq, summary FROM harness_runner_run \
     WHERE session_ref=?1 AND seq<?3 \
     AND json_extract(summary,'$.lineage')=?2 \
     AND json_extract(summary,'$.state') IS NOT 'retracted' \
     ORDER BY seq DESC LIMIT 1";

impl Tx<'_> {
    pub(super) fn all_runs<T: DeserializeOwned>(&self, calls: bool) -> rusqlite::Result<Vec<T>> {
        let ids = self
            .tx
            .prepare("SELECT run_id FROM harness_runner_run WHERE session_ref=?1 ORDER BY seq")?
            .query_map([self.session_ref], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        ids.iter()
            .map(|id| {
                self.load_run(id, calls)?
                    .ok_or(rusqlite::Error::InvalidQuery)
            })
            .collect()
    }

    /// The newest run of `lineage` that was not retracted, among the runs stored before
    /// `before` (a run's `seq`; `None` reads from the newest), with its `seq`. It reads
    /// the record [`Tx::run_summary`] reads, but not the run's steer members. One row is
    /// read, walking the session's runs newest first, so a session's older runs cost
    /// nothing however many there are.
    pub(crate) fn newest_run_summary<T: DeserializeOwned>(
        &self,
        lineage: &str,
        before: Option<i64>,
    ) -> rusqlite::Result<Option<(i64, T)>> {
        let row = self
            .tx
            .query_row(
                NEWEST_RUN_SUMMARY,
                params![self.session_ref, lineage, before.unwrap_or(i64::MAX)],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()?;
        row.map(|(seq, raw)| Ok((seq, parse(&raw, Kind::Run)?)))
            .transpose()
    }

    fn store_payload(&self, id: &str, mut value: Value) -> rusqlite::Result<()> {
        let object = value.as_object_mut().ok_or(rusqlite::Error::InvalidQuery)?;
        object.remove("calls");
        object.remove("steers");
        object.remove("call_cursors");
        object.insert("calls_external".into(), json!(true));
        encoded(Kind::Run);
        let raw = encode(&value)?;
        self.tx.execute("INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary) VALUES (?1,?2,COALESCE((SELECT seq FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2),(SELECT COALESCE(MAX(seq),0)+1 FROM harness_runner_run WHERE session_ref=?1)),?3,?3) ON CONFLICT(session_ref,run_id) DO UPDATE SET record=excluded.record,summary=excluded.summary",params![self.session_ref,id,raw])?;
        written(Kind::Run);
        // Release the run's account admissions only after the terminal state commits.
        // Collecting here covers completion, cancellation, history lineage changes
        // and host shutdown, regardless of which runner path ends the run. How it ended
        // goes along, so routing can hear of a transient provider failure first.
        if let Some(state) = value["state"]
            .as_str()
            .filter(|state| !matches!(*state, "pending" | "active"))
        {
            self.finished_runs.borrow_mut().insert(
                id.to_owned(),
                crate::routing::RunEnd {
                    state: state.to_owned(),
                    error: value.get("error").filter(|e| !e.is_null()).cloned(),
                    ended_at_ms: value["ended_at"].as_u64(),
                },
            );
        }
        Ok(())
    }

    pub(crate) fn put_run_state(
        &self,
        id: &str,
        run: &crate::runner::RunRecord,
    ) -> rusqlite::Result<()> {
        debug_assert!(
            run.calls.is_empty(),
            "live run state must not hydrate calls"
        );
        self.store_payload(
            id,
            serde_json::to_value(run)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?,
        )?;
        for send in &run.steers {
            self.join_run(id, send)?;
        }
        Ok(())
    }

    /// An explicit reader or recovery rewrite may replace the run's complete call
    /// list. Live ingestion uses `upsert_call` instead of this operation.
    pub(super) fn store_run<T: Serialize>(&self, id: &str, record: &T) -> rusqlite::Result<()> {
        let value = serde_json::to_value(record)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        let header = Value::Object(
            value
                .as_object()
                .ok_or(rusqlite::Error::InvalidQuery)?
                .iter()
                .filter(|(key, _)| !matches!(key.as_str(), "calls" | "call_cursors" | "steers"))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        );
        self.store_payload(id, header)?;
        if let Some(calls) = value["calls"].as_array() {
            let old=self.tx.prepare("SELECT slot,native_mid FROM harness_runner_call WHERE session_ref=?1 AND run_id=?2")?.query_map(params![self.session_ref,id],|row| Ok((row.get::<_,usize>(0)?,row.get::<_,String>(1)?)))?.collect::<rusqlite::Result<std::collections::BTreeMap<_,_>>>()?;
            let removed = self.tx.execute(
                "DELETE FROM harness_runner_call WHERE session_ref=?1 AND run_id=?2",
                params![self.session_ref, id],
            )?;
            for _ in 0..removed {
                written(Kind::Call);
            }
            for (slot, call) in calls.iter().enumerate() {
                let numbered=self.tx.query_row("SELECT mid FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",params![self.session_ref,value["lineage"].as_str(),call["ordinal"].as_u64()],|row| row.get::<_,String>(0)).optional()?;
                let call = &if numbered.is_some() {
                    stored_call(call)
                } else {
                    call.clone()
                };
                let mid = numbered
                    .or_else(|| old.get(&slot).cloned())
                    .unwrap_or_else(|| format!("legacy:{id}:{slot}"));
                let position = call["position"].as_u64().unwrap_or(slot as u64);
                encoded(Kind::Call);
                self.tx.execute("INSERT INTO harness_runner_call(session_ref,run_id,slot,native_mid,position,tool_call_id,outcome,record) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",params![self.session_ref,id,slot,mid,position,call["tool_call_id"].as_str().unwrap_or_default(),call["outcome"].as_str().unwrap_or("pending"),encode(call)?])?;
                written(Kind::Call);
            }
        }
        if let Some(steers) = value["steers"].as_array() {
            let removed = self.tx.execute(
                "DELETE FROM harness_runner_run_steer WHERE session_ref=?1 AND run_id=?2",
                params![self.session_ref, id],
            )?;
            for _ in 0..removed {
                written(Kind::Run);
            }
            for send in steers.iter().filter_map(Value::as_str) {
                self.join_run(id, send)?;
            }
        }
        if let Some(cursors) = value["call_cursors"].as_object() {
            let removed = self.tx.execute(
                "DELETE FROM harness_runner_call_cursor WHERE session_ref=?1 AND run_id=?2",
                params![self.session_ref, id],
            )?;
            for _ in 0..removed {
                written(Kind::Call);
            }
            for (cursor, offset) in cursors {
                self.tx.execute("INSERT INTO harness_runner_call_cursor(session_ref,run_id,cursor,offset) VALUES (?1,?2,?3,?4)",params![self.session_ref,id,cursor,offset.as_u64()])?;
                written(Kind::Call);
            }
        }
        Ok(())
    }

    pub(crate) fn has_open_calls(&self, id: &str) -> rusqlite::Result<bool> {
        self.tx.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_call WHERE session_ref=?1 AND run_id=?2 AND outcome IN ('pending','indeterminate'))",params![self.session_ref,id],|row| row.get(0))
    }

    pub(crate) fn put_live_call(
        &self,
        run: &str,
        mid: &str,
        call: &cortexkit_role_llm_runner::tool_calls::RunToolCall,
    ) -> rusqlite::Result<()> {
        encoded(Kind::Call);
        let record = encode(call)?;
        if self.tx.execute("INSERT INTO harness_runner_live_call(session_ref,run_id,native_mid,position,tool_call_id,record) VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(session_ref,native_mid,position) DO UPDATE SET run_id=excluded.run_id,tool_call_id=excluded.tool_call_id,record=excluded.record WHERE record!=excluded.record",params![self.session_ref,run,mid,call.position.unwrap_or(0),call.tool_call_id,record])? > 0 {
            written(Kind::Call);
        }
        Ok(())
    }

    pub(crate) fn clear_live_message(&self, mid: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_live_call WHERE session_ref=?1 AND native_mid=?2",
            params![self.session_ref, mid],
        )?;
        Ok(())
    }

    pub(crate) fn live_source_mids(&self) -> rusqlite::Result<Vec<String>> {
        let mut mids: std::collections::BTreeSet<String> = self.tx.prepare("SELECT native_mid FROM harness_runner_live_call WHERE session_ref=?1 UNION SELECT mid FROM harness_runner_native_pending WHERE session_ref=?1")?.query_map([self.session_ref], |row|row.get(0))?.collect::<rusqlite::Result<_>>()?;
        if let Some(controls) = self.transport()?.1["live_controls"].as_object() {
            mids.extend(controls.keys().cloned());
        }
        Ok(mids.into_iter().collect())
    }

    /// Whether any source is still in flight for a run boundary: a live tool call, an
    /// unfinished native message, or a live entry for anything but a user message. A
    /// user message is complete once OpenCode stores it; its entry only records that its
    /// start was announced until a batch takes it in, and a step refused before any
    /// batch can leave it there for good. An entry whose role isn't recorded still
    /// counts.
    pub(crate) fn sources_in_flight(&self) -> rusqlite::Result<bool> {
        let rows: bool = self.tx.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_live_call WHERE session_ref=?1) OR EXISTS(SELECT 1 FROM harness_runner_native_pending WHERE session_ref=?1)", [self.session_ref], |row| row.get(0))?;
        Ok(rows
            || self.transport()?.1["live_controls"]
                .as_object()
                .is_some_and(|controls| controls.values().any(|entry| entry["role"] != "user")))
    }

    pub(crate) fn source_retired(&self, mid: &str) -> rusqlite::Result<bool> {
        self.tx.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_retired_source WHERE session_ref=?1 AND mid=?2)",params![self.session_ref,mid],|row|row.get(0))
    }

    pub(crate) fn retire_sources(&self, mids: &[String]) -> rusqlite::Result<()> {
        if mids.is_empty() {
            return Ok(());
        }
        let (_, mut state) = self.transport()?;
        for mid in mids {
            self.clear_live_message(mid)?;
            self.forget_pending_native(mid)?;
            if let Some(pending) = state["native_pending"].as_object_mut() {
                pending.remove(mid);
                if pending.is_empty() {
                    state.as_object_mut().unwrap().remove("native_pending");
                }
            }
            // Native IDs are never reused. Keep only an ID fence so a delayed
            // plugin update cannot recreate a source that cleanup removed.
            self.tx.execute(
                "INSERT OR IGNORE INTO harness_runner_retired_source VALUES (?1,?2)",
                params![self.session_ref, mid],
            )?;
            if let Some(controls) = state["live_controls"].as_object_mut() {
                controls.remove(mid);
            }
        }
        self.put_transport(&state)?;
        Ok(())
    }

    pub(crate) fn live_tool_ids(&self, run: &str) -> rusqlite::Result<Vec<(String, String)>> {
        self.tx.prepare("SELECT native_mid,tool_call_id FROM harness_runner_live_call WHERE session_ref=?1 AND run_id=?2 ORDER BY native_mid,position")?.query_map(params![self.session_ref,run], |row| Ok((row.get(0)?,row.get(1)?)))?.collect()
    }

    /// The calls the host reported running for run `run` from messages the runner hasn't
    /// stored yet, each with the message holding it, as `put_live_call` kept them: the
    /// call's name, arguments, position and the ordinal its message will take.
    pub(crate) fn live_calls(
        &self,
        run: &str,
    ) -> rusqlite::Result<Vec<(String, cortexkit_role_llm_runner::tool_calls::RunToolCall)>> {
        self.tx
            .prepare("SELECT native_mid,record FROM harness_runner_live_call WHERE session_ref=?1 AND run_id=?2 ORDER BY native_mid,position")?
            .query_map(params![self.session_ref, run], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .map(|row| {
                let (mid, raw) = row?;
                Ok((mid, parse(&raw, Kind::Call)?))
            })
            .collect()
    }

    pub(crate) fn live_tool(
        &self,
        mid: &str,
        call: &str,
    ) -> rusqlite::Result<Option<cortexkit_role_llm_runner::tool_calls::RunToolCall>> {
        self.tx.query_row("SELECT record FROM harness_runner_live_call WHERE session_ref=?1 AND native_mid=?2 AND tool_call_id=?3 LIMIT 1", params![self.session_ref,mid,call], |row| row.get::<_,String>(0)).optional()?.map(|raw| parse(&raw,Kind::Call)).transpose()
    }

    /// Where the controls of message `mid` begin in the session's event log, as
    /// `(wal_seq, sub_index)`: the earliest of its newest `message_started`, when
    /// `announced` (its start went out), and the newest `tool_started` of each call in
    /// `calls`. A call's start is looked for too because a host can report a call running
    /// before the runner has stored, and so announced, the message holding it: Pi runs a
    /// reply's calls before the runner takes the reply in, so their starts come first.
    ///
    /// `None` when the controls looked for aren't among the session's newest
    /// [`STEP_START_SCAN`] events: an announced message's start, or for a message not
    /// announced yet, any call's.
    pub(crate) fn controls_start(
        &self,
        mid: &str,
        announced: bool,
        calls: &[String],
    ) -> rusqlite::Result<Option<(u64, u64)>> {
        let mut query = self.tx.prepare(
            "SELECT wal_seq, sub_index, json_extract(event,'$.event.type'), json_extract(event,'$.event.tool_call_id') \
             FROM (SELECT wal_seq, sub_index, event FROM harness_runner_event WHERE session_ref=?1 \
                   ORDER BY wal_seq DESC, sub_index DESC LIMIT ?3) \
             WHERE json_valid(event) AND json_extract(event,'$.event.mid')=?2 \
               AND json_extract(event,'$.event.type') IN ('message_started','tool_started') \
             ORDER BY wal_seq DESC, sub_index DESC",
        )?;
        let mut rows = query.query(params![self.session_ref, mid, STEP_START_SCAN])?;
        let mut wanted: Vec<&String> = calls.iter().collect();
        // A message not announced has no start to look for.
        let mut message = !announced;
        let mut start = None;
        // Newest first, so every control taken is older than the one before it.
        while let Some(row) = rows.next()? {
            let kind: Option<String> = row.get(2)?;
            let call: Option<String> = row.get(3)?;
            let take = match kind.as_deref() {
                Some("message_started") => !std::mem::replace(&mut message, true),
                Some("tool_started") => {
                    let before = wanted.len();
                    wanted.retain(|wanted| Some(wanted.as_str()) != call.as_deref());
                    wanted.len() != before
                }
                _ => false,
            };
            if take {
                start = Some((row.get::<_, i64>(0)? as u64, row.get::<_, i64>(1)? as u64));
            }
            if message && wanted.is_empty() {
                break;
            }
        }
        Ok(start.filter(|_| message))
    }

    pub(crate) fn pending_call_mids(&self) -> rusqlite::Result<Vec<String>> {
        self.tx.prepare("SELECT native_mid FROM harness_runner_call WHERE session_ref=?1 AND outcome='pending' UNION SELECT mid FROM harness_runner_native_pending WHERE session_ref=?1")?
            .query_map([self.session_ref], |row| row.get(0))?.collect()
    }

    pub(crate) fn note_pending_native(&self, mid: &str, message: &Value) -> rusqlite::Result<()> {
        if (message["info"]["role"] == "assistant"
            && !message["info"]["time"]["completed"].is_number()
            && !message["info"]["error"].is_object())
            || message["parts"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|part| part["type"] == "tool" && part["state"]["status"] == "pending")
        {
            self.defer_native_input(
                mid,
                message,
                message["info"]["time"]["completed"].is_number(),
            )?;
        } else if !message["info"]["role"].is_null() {
            self.forget_pending_native(mid)?;
        }
        // A report carrying only one of a message's parts (a tool part's update, with
        // no role) says nothing about whether the message has finished. OpenCode keeps
        // updating a running call's title and metadata, so forgetting here would drop the
        // fence of an assistant still running and let a later message take its ordinal
        // ahead of it.
        Ok(())
    }

    pub(crate) fn forget_pending_native(&self, mid: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_native_pending WHERE session_ref=?1 AND mid=?2",
            params![self.session_ref, mid],
        )?;
        let (_, mut state) = self.transport()?;
        if state["native_pending"]
            .as_object_mut()
            .and_then(|map| map.remove(mid))
            .is_some()
        {
            if state["native_pending"]
                .as_object()
                .is_some_and(|map| map.is_empty())
            {
                state.as_object_mut().unwrap().remove("native_pending");
            }
            self.put_transport(&state)?;
        }
        Ok(())
    }

    /// Keep a native write's identity and existing creation time without giving it
    /// a transcript ordinal. Receipts and owners do not prove a finished prefix.
    pub(crate) fn defer_native_input(
        &self,
        mid: &str,
        message: &Value,
        settled: bool,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_native_pending(session_ref,mid) VALUES (?1,?2)",
            params![self.session_ref, mid],
        )?;
        let (_, mut state) = self.transport()?;
        if !state["native_pending"].is_object() {
            state["native_pending"] = serde_json::json!({});
        }
        let previous = &state["native_pending"][mid];
        let parent = message["info"]
            .get("parentID")
            .cloned()
            .unwrap_or_else(|| previous["parent"].clone());
        let pending = serde_json::json!({"created":message["info"]["time"]["created"].as_u64().or_else(||previous["created"].as_u64()).unwrap_or(0),"role":message["info"]["role"],"parent":parent,"settled":settled || previous["settled"]==true});
        if previous == &pending {
            return Ok(());
        }
        state["native_pending"][mid] = pending;
        self.put_transport(&state)?;
        Ok(())
    }

    /// Whether `decoded`, a host message the runner hasn't numbered, must wait: another
    /// unfinished host message it hasn't numbered either comes before it, or it is itself
    /// still unfinished. The message's id, creation time and whether the host wrote it
    /// come from its codec, because a Pi entry keeps its id at the top level where an
    /// OpenCode 1 message keeps it in `info`.
    pub(crate) fn unfinished_native_before(
        &self,
        decoded: &super::entry_codec::DecodedEntry<'_>,
    ) -> rusqlite::Result<bool> {
        if !decoded.native {
            return Ok(false);
        }
        let Some(mid) = decoded.mid else {
            return Err(super::entries::refusal(
                super::entries::EntryError::Invalid(
                    "the host's entry codec read no id from the entry",
                ),
            ));
        };
        let message = decoded.value;
        let created = decoded.created;
        let (_, state) = self.transport()?;
        for (other, fence) in state["native_pending"].as_object().into_iter().flatten() {
            if self.message_assignment(other)?.is_some() {
                continue;
            }
            if other == mid {
                if fence["settled"] != true
                    && !message["info"]["time"]["completed"].is_number()
                    && !message["info"]["error"].is_object()
                {
                    return Ok(true);
                }
            } else if fence["parent"].as_str() == Some(mid) {
                continue;
            } else if fence["created"].as_u64().unwrap_or(0) == 0
                || created == 0
                || (fence["created"].as_u64().unwrap_or(0), other.as_str()) < (created, mid)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Where each of a run's calls sits, in slot order: the message that holds it and
    /// its position among that message's tool calls.
    pub(crate) fn call_places(&self, run_id: &str) -> rusqlite::Result<Vec<(String, u32)>> {
        self.tx
            .prepare("SELECT native_mid, position FROM harness_runner_call WHERE session_ref=?1 AND run_id=?2 ORDER BY slot")?
            .query_map(params![self.session_ref, run_id], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
    }

    /// One page of call records that still hold their arguments, in (run, slot) order.
    /// A record whose numbered message the harness holds, digest-checked, with the
    /// same arguments at the call's position drops them; the rest keep them. Records
    /// written before calls stopped keeping arguments are released this way.
    pub(crate) fn release_call_args(
        &self,
        codec: &dyn super::entry_codec::EntryCodec,
        after: Option<(String, u64)>,
        limit: usize,
    ) -> rusqlite::Result<super::entries::Released> {
        let (run, slot) = after.unwrap_or_default();
        let rows: Vec<(String, u64, String, u32, String)> = self
            .tx
            .prepare(
                "SELECT run_id, slot, native_mid, position, record FROM harness_runner_call
                 WHERE session_ref=?1 AND COALESCE(json_type(record,'$.args'),'null') <> 'null'
                   AND (run_id, slot) > (?2, ?3)
                 ORDER BY run_id, slot LIMIT ?4",
            )?
            .query_map(params![self.session_ref, run, slot, limit as i64], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            })?
            .collect::<rusqlite::Result<_>>()?;
        let next = (rows.len() == limit)
            .then(|| rows.last().map(|row| (row.0.clone(), row.1)))
            .flatten();
        let (mut released, mut kept) = (0, 0);
        for (run_id, slot, mid, position, raw) in rows {
            let lineage: Option<String> = self
                .tx
                .query_row(
                    "SELECT lineage FROM harness_runner_entry WHERE session_ref=?1 AND mid=?2 LIMIT 1",
                    params![self.session_ref, mid],
                    |row| row.get(0),
                )
                .optional()?;
            let held = match lineage {
                Some(lineage) => self
                    .call_messages(&lineage, &[mid.as_str()])?
                    .remove(&mid)
                    .flatten(),
                None => None,
            };
            let mut record: Value = parse(&raw, Kind::Call)?;
            let same = held
                .as_ref()
                .and_then(|message| codec.tool_call_at(message, position as usize))
                .is_some_and(|call| call.input == record["args"]);
            if !same {
                kept += 1;
                continue;
            }
            record["args"] = Value::Null;
            self.tx.execute(
                "UPDATE harness_runner_call SET record=?4 WHERE session_ref=?1 AND run_id=?2 AND slot=?3",
                params![self.session_ref, run_id, slot, encode(&record)?],
            )?;
            written(Kind::Call);
            released += 1;
        }
        Ok(super::entries::Released {
            next,
            released,
            kept,
        })
    }

    pub(crate) fn upsert_call(
        &self,
        id: &str,
        mid: &str,
        call: &cortexkit_role_llm_runner::tool_calls::RunToolCall,
    ) -> rusqlite::Result<bool> {
        let position = call.position.unwrap_or(0);
        let old=self.tx.query_row("SELECT slot,outcome FROM harness_runner_call WHERE session_ref=?1 AND run_id=?2 AND native_mid=?3 AND position=?4",params![self.session_ref,id,mid,position],|row| Ok((row.get::<_,u64>(0)?,row.get::<_,String>(1)?))).optional()?;
        if old.is_some() {
            decoded(Kind::Call);
        }
        let slot=match &old { Some((slot,_)) => *slot, None => self.tx.query_row("SELECT COALESCE(MAX(slot)+1,0) FROM harness_runner_call WHERE session_ref=?1 AND run_id=?2",params![self.session_ref,id],|row| row.get(0))? };
        encoded(Kind::Call);
        let call_record = serde_json::to_value(call)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        let call_record = if self.message_assignment(mid)?.is_some() {
            stored_call(&call_record)
        } else {
            call_record
        };
        self.tx.execute("INSERT INTO harness_runner_call(session_ref,run_id,slot,native_mid,position,tool_call_id,outcome,record) VALUES (?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(session_ref,run_id,slot) DO UPDATE SET native_mid=excluded.native_mid,position=excluded.position,tool_call_id=excluded.tool_call_id,outcome=excluded.outcome,record=excluded.record",params![self.session_ref,id,slot,mid,position,call.tool_call_id,call.outcome,encode(&call_record)?])?;
        written(Kind::Call);
        Ok(
            !matches!(call.outcome.as_str(), "pending" | "indeterminate")
                && old.is_none_or(|(_, outcome)| {
                    matches!(outcome.as_str(), "pending" | "indeterminate")
                }),
        )
    }
    pub(super) fn record_rows<T: DeserializeOwned>(
        &self,
        sql: &str,
        kind: Kind,
    ) -> rusqlite::Result<Vec<T>> {
        let mut query = self.tx.prepare(sql)?;
        let raw = query.query_map([self.session_ref], |row| row.get::<_, String>(0))?;
        raw.map(|raw| parse(&raw?, kind)).collect()
    }
    pub(crate) fn live_sends<T: DeserializeOwned>(&self) -> rusqlite::Result<Vec<T>> {
        self.record_rows("SELECT record FROM harness_runner_send WHERE session_ref=?1 AND json_extract(record,'$.lineage')=(SELECT json_extract(record,'$.lineage') FROM harness_runner_session WHERE session_ref=?1) AND json_extract(record,'$.state')='accepted' AND (COALESCE(json_extract(record,'$.delivered.as'),'pending')='pending' OR json_extract(record,'$.reconcile_deadline_ms') IS NOT NULL) ORDER BY seq",Kind::Send)
    }
    /// Parking must not hide unresolved deliveries retained across a lineage move.
    pub(crate) fn has_unsettled_sends(&self) -> rusqlite::Result<bool> {
        let mut query = self.tx.prepare("SELECT json_extract(record,'$.state'),json_extract(record,'$.delivered'),json_extract(record,'$.reconcile_deadline_ms'),json_type(record,'$.delivered') FROM harness_runner_send WHERE session_ref=?1")?;
        let rows = query.query_map([self.session_ref], |row| {
            Ok((
                row.get::<_, Option<String>>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<u64>>(2)?,
                row.get::<_, Option<String>>(3)?,
            ))
        })?;
        for row in rows {
            let (state, delivered, reconciliation, delivered_type) = row?;
            if reconciliation.is_some() {
                return Ok(true);
            }
            match state.as_deref() {
                Some("retracted" | "superseded" | "expired") => continue,
                Some("accepted") => {
                    // JSON extraction also unwraps strings; do not mistake an
                    // encoded object inside a string for delivery metadata.
                    if delivered_type.as_deref() != Some("object") {
                        return Ok(true);
                    }
                    let Some(delivered) = delivered else {
                        return Ok(true);
                    };
                    let delivered: cortexkit_role_llm_runner::send::Delivered =
                        serde_json::from_str(&delivered).map_err(|error| {
                            rusqlite::Error::ToSqlConversionFailure(Box::new(error))
                        })?;
                    if !delivered.is_delivered()
                        && !matches!(delivered.r#as.as_str(), "unknown" | "not_sent")
                    {
                        return Ok(true);
                    }
                }
                _ => return Ok(true),
            }
        }
        Ok(false)
    }
    /// Clear only this flag; sealing may have committed newer compaction floors.
    pub(crate) fn clear_parked_recovery(
        &self,
    ) -> rusqlite::Result<Option<crate::runner::SessionRecord>> {
        self.tx.execute("UPDATE harness_runner_session SET record=json_set(record,'$.parked_recovery',json('false')) WHERE session_ref=?1", [self.session_ref])?;
        self.session()
    }
    /// Startup recovery published the restored session's new history line.
    pub(crate) fn clear_restore_recovery(&self) -> rusqlite::Result<()> {
        self.tx.execute("UPDATE harness_runner_session SET record=json_remove(record,'$.restore_recovery') WHERE session_ref=?1", [self.session_ref])?;
        Ok(())
    }
    pub(crate) fn set_parking_flags(
        &self,
        parked: bool,
        recovery: bool,
    ) -> rusqlite::Result<Option<crate::runner::SessionRecord>> {
        // Parking is a lifetime change like any typed session rewrite (put_session):
        // it must wake lifetime watchers, which revoke the plugin's tool gate.
        let was_parked = self.session::<Value>()?.map(|old| old["parked"] == true);
        if was_parked.is_some_and(|was| was != parked) {
            self.lifetime_changed.set(true);
        }
        self.tx.execute("UPDATE harness_runner_session SET record=json_set(record,'$.parked',json(?2),'$.parked_recovery',json(CASE WHEN json_extract(record,'$.parked_recovery')=1 OR ?3 THEN 'true' ELSE 'false' END)) WHERE session_ref=?1", params![self.session_ref,if parked {"true"} else {"false"},recovery])?;
        self.session()
    }
    pub(crate) fn send_by_proof<T: DeserializeOwned>(
        &self,
        proof: &str,
    ) -> rusqlite::Result<Option<T>> {
        self.tx.query_row("SELECT record FROM harness_runner_send WHERE session_ref=?1 AND json_extract(record,'$.ordered.proof_id')=?2 AND json_extract(record,'$.ordered.proof_id') IS NOT NULL",params![self.session_ref,proof],|row|row.get::<_,String>(0)).optional()?.map(|raw|parse(&raw,Kind::Send)).transpose()
    }
    pub(crate) fn live_runs<T: DeserializeOwned>(&self) -> rusqlite::Result<Vec<T>> {
        self.record_rows("SELECT summary FROM harness_runner_run WHERE session_ref=?1 AND json_extract(summary,'$.lineage')=(SELECT json_extract(record,'$.lineage') FROM harness_runner_session WHERE session_ref=?1) AND json_extract(summary,'$.state') IN ('active','pending') ORDER BY seq",Kind::Run)
    }
    pub(crate) fn run_state<T: DeserializeOwned>(&self, id: &str) -> rusqlite::Result<Option<T>> {
        self.tx
            .query_row(
                "SELECT summary FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2",
                params![self.session_ref, id],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .map(|raw| parse(&raw, Kind::Run))
            .transpose()
    }
    pub(crate) fn mid_owner(
        &self,
        mid: &str,
    ) -> rusqlite::Result<Option<(String, Option<String>)>> {
        self.tx.query_row("SELECT run_id,delivered_as FROM harness_runner_mid_owner WHERE session_ref=?1 AND mid=?2",params![self.session_ref,mid],|row| Ok((row.get(0)?,row.get(1)?))).optional()
    }
    pub(crate) fn has_active_run(&self, lineage: &str) -> rusqlite::Result<bool> {
        // Keep the live-state predicate so SQLite can use the partial index,
        // then distinguish an active run from accepted future inputs.
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_run WHERE session_ref=?1
             AND json_extract(summary,'$.lineage')=?2
             AND json_extract(summary,'$.state') IN ('active','pending')
             AND json_extract(summary,'$.state')='active')",
            params![self.session_ref, lineage],
            |row| row.get(0),
        )
    }
    /// The facts kept beside user message `mid` from the send that wrote it: its sender,
    /// the sender's key for that send, its `client_message_id` and its display marks.
    pub(crate) fn message_send_facts(&self, mid: &str) -> rusqlite::Result<SendFacts> {
        // A steer may join another principal's run. Join the exact native receipt,
        // not the run owner, and keep this metadata outside the stored message.
        type Row = (
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        );
        let found: Option<Row> = self
            .tx
            .query_row(MESSAGE_SEND_FACTS, params![self.session_ref, mid], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            })
            .optional()?;
        let Some((sender, client_message_id, marks, record_key, text, delivered_as)) = found else {
            return Ok(SendFacts::default());
        };
        Ok(SendFacts {
            // The record's key names the sender too; readers get the caller's own key,
            // exactly as the send's notices name it, and only beside a sender: a record
            // from before senders were kept holds an owner's key with no one to name.
            send_id: record_key
                .filter(|_| sender.is_some())
                .map(|key| crate::runner::notices::caller_send_id(&key)),
            sender,
            client_message_id,
            marks: marks
                .map(|marks| decode(&marks))
                .transpose()?
                .unwrap_or_default(),
            text,
            delivered_as,
        })
    }
    /// The deliveries that wrote any of `mids`, each with its send's sender, template,
    /// keep mark and whether its notice mark counts for mapping, and beside it the
    /// send's `speaks_for` mark, when it has one. It reads only those messages'
    /// deliveries, through the index of deliveries by the message they wrote, so its cost
    /// follows `mids`, not every send the session had.
    pub(crate) fn delivered_messages(
        &self,
        mids: &[&str],
    ) -> rusqlite::Result<
        Vec<(
            super::DeliveredMessage,
            Option<cortexkit_role_llm_runner::message_marks::SpeaksFor>,
        )>,
    > {
        let mut out = Vec::new();
        let mut statement = self.tx.prepare_cached(DELIVERED_MESSAGE)?;
        for mid in mids {
            let rows = statement.query_map(params![self.session_ref, mid], |row| {
                Ok((
                    (
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ),
                    row.get::<_, Option<String>>(5)?,
                ))
            })?;
            for row in rows {
                let (delivered, speaks_for) = row?;
                let speaks_for = speaks_for.map(|mark| decode(&mark)).transpose()?;
                out.push((delivered, speaks_for));
            }
        }
        Ok(out)
    }
    /// Whether a send's delivery was handed to the host and isn't yet bound to the
    /// message it wrote. Until it is, a user message the host just stored may be that
    /// delivery's, so its sender isn't known yet (runner contract `message_senders`).
    pub(crate) fn delivery_awaiting_binding(&self) -> rusqlite::Result<bool> {
        self.tx.query_row(
            DELIVERY_AWAITING_BINDING,
            params![self.session_ref],
            |row| row.get(0),
        )
    }
    /// Where the plugin's window was last acknowledged: the newest host entry's id,
    /// ordinal, served digest and last part id, read from the index alone. It never
    /// reads the message body, which the harness may already have deleted: the plugin
    /// learns of that deletion only after an open succeeds.
    pub(crate) fn newest_host_ack(&self, lineage: &str) -> rusqlite::Result<Option<HostAck>> {
        self.tx
            .query_row(
                "SELECT e.mid, e.ordinal, e.entry_digest,
                        (SELECT p.native_id FROM harness_runner_entry_part p
                         WHERE p.session_ref=e.session_ref AND p.lineage=e.lineage AND p.mid=e.mid
                         ORDER BY p.wire_part DESC LIMIT 1)
                 FROM harness_runner_entry e
                 WHERE e.session_ref=?1 AND e.lineage=?2 AND e.origin='host'
                 ORDER BY e.ordinal DESC LIMIT 1",
                params![self.session_ref, lineage],
                |row| {
                    Ok(HostAck {
                        mid: row.get(0)?,
                        ordinal: row.get(1)?,
                        digest: row.get(2)?,
                        last_part_id: row.get(3)?,
                    })
                },
            )
            .optional()
    }
    pub(crate) fn owned_ranges(&self, lineage: &str) -> rusqlite::Result<Vec<(u64, u64)>> {
        let mut query=self.tx.prepare("SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND origin='runner' ORDER BY ordinal")?;
        let mut ranges: Vec<(u64, u64)> = Vec::new();
        for ordinal in query.query_map(params![self.session_ref, lineage], |row| {
            row.get::<_, u64>(0)
        })? {
            let ordinal = ordinal?;
            if let Some(last) = ranges.last_mut().filter(|last| last.1 == ordinal) {
                last.1 += 1;
            } else {
                ranges.push((ordinal, ordinal + 1));
            }
        }
        Ok(ranges)
    }
    pub(crate) fn bind_mid_owner(
        &self,
        mid: &str,
        run: &str,
        delivered: Option<&str>,
    ) -> rusqlite::Result<()> {
        self.tx.execute("INSERT INTO harness_runner_mid_owner(session_ref,mid,run_id,delivered_as) VALUES (?1,?2,?3,?4) ON CONFLICT(session_ref,mid) DO UPDATE SET run_id=excluded.run_id,delivered_as=COALESCE(excluded.delivered_as,delivered_as)",params![self.session_ref,mid,run,delivered])?;
        let (_, mut state) = self.transport()?;
        if state["last_user_mid"] == mid && state["last_user_run"] != run {
            state["last_user_run"] = json!(run);
            self.put_transport(&state)?;
        }
        Ok(())
    }
    pub(crate) fn window_landings(
        &self,
        lineage: &str,
    ) -> rusqlite::Result<Vec<crate::runner::SendRecord>> {
        let mut query=self.tx.prepare("SELECT s.record FROM harness_runner_entry e CROSS JOIN harness_runner_send s INDEXED BY harness_runner_landing_mid WHERE e.session_ref=?1 AND e.lineage=?2 AND e.origin='host' AND s.session_ref=e.session_ref AND json_extract(s.record,'$.ordered.tool_result.mid')=e.mid AND json_extract(s.record,'$.ordered.tool_result') IS NOT NULL ORDER BY s.seq")?;
        let records = query
            .query_map(params![self.session_ref, lineage], |row| {
                row.get::<_, String>(0)
            })?
            .map(|raw| parse(&raw?, Kind::Send))
            .collect();
        records
    }
    fn members(&self, id: &str) -> rusqlite::Result<Vec<String>> {
        self.tx.prepare("SELECT send_id FROM harness_runner_run_steer WHERE session_ref=?1 AND run_id=?2 ORDER BY seq")?.query_map(params![self.session_ref,id],|row| { decoded(Kind::Run); row.get(0) })?.collect()
    }
    pub(crate) fn join_run(&self, id: &str, send: &str) -> rusqlite::Result<()> {
        if self.tx.execute("INSERT OR IGNORE INTO harness_runner_run_steer(session_ref,run_id,seq,send_id) SELECT ?1,?2,COALESCE(MAX(seq)+1,0),?3 FROM harness_runner_run_steer WHERE session_ref=?1 AND run_id=?2",params![self.session_ref,id,send])? > 0 { written(Kind::Run); }
        Ok(())
    }
    pub(super) fn load_run<T: DeserializeOwned>(
        &self,
        id: &str,
        calls: bool,
    ) -> rusqlite::Result<Option<T>> {
        let column = if calls { "record" } else { "summary" };
        let raw = self
            .tx
            .query_row(
                &format!(
                    "SELECT {column} FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2"
                ),
                params![self.session_ref, id],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        let Some(raw) = raw else { return Ok(None) };
        let mut value: Value = parse(&raw, Kind::Run)?;
        value["steers"] = json!(self.members(id)?);
        if calls && value["calls_external"] == true {
            let mut query=self.tx.prepare("SELECT record FROM harness_runner_call WHERE session_ref=?1 AND run_id=?2 ORDER BY slot")?;
            let records = query
                .query_map(params![self.session_ref, id], |row| row.get::<_, String>(0))?
                .map(|raw| parse::<Value>(&raw?, Kind::Call))
                .collect::<rusqlite::Result<Vec<_>>>()?;
            value["calls"] = json!(records);
            let cursors=self.tx.prepare("SELECT cursor,offset FROM harness_runner_call_cursor WHERE session_ref=?1 AND run_id=?2")?.query_map(params![self.session_ref,id],|row| { decoded(Kind::Call); Ok((row.get::<_,String>(0)?,row.get::<_,usize>(1)?)) })?.collect::<rusqlite::Result<std::collections::BTreeMap<_,_>>>()?;
            value["call_cursors"] = json!(cursors);
        }
        serde_json::from_value(value)
            .map(Some)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
    }
}

/// The newest host entry as the plugin's window acknowledged it (`newest_host_ack`).
pub(crate) struct HostAck {
    pub mid: String,
    pub ordinal: u64,
    /// The served message's digest, the same digest a read checks the body against.
    pub digest: String,
    /// The native id of the message's last part, in the order the harness sent them.
    pub last_part_id: Option<String>,
}

/// A call record for a numbered message, as the runner stores it: everything but the
/// call's arguments, which the harness already stores in that message. `run.tool_calls`
/// rebuilds them from there under the message's digest check. A call whose message
/// isn't numbered yet, one still being written, keeps its arguments until it is.
fn stored_call(call: &Value) -> Value {
    let mut call = call.clone();
    if let Some(record) = call.as_object_mut() {
        record.insert("args".into(), Value::Null);
    }
    call
}
