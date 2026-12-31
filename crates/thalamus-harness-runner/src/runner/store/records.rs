//! Bounded live metadata reads and independently updated call records. Explicit
//! run readers may hydrate a run's history; model-step observation never does.
use super::{decode, encode, params, OptionalExtension, Tx};
use crate::neutral::reply_text::Replies;
use crate::sqlite_integer::{optional_sql_i64, read_optional_u64, read_u64, read_usize, sql_i64};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use thalamus_harness::ledger::delivery_text_sha256;

type LiveRunRows = Vec<(String, String)>;

#[cfg(test)]
mod idle_tests;

const SESSION_HAS_SUBMIT_RUN: &str = "SELECT EXISTS(
    SELECT 1 FROM harness_runner_run WHERE session_ref=?1
    AND json_extract(summary,'$.structured_request.mode')='submit_tool')";
const RUN_OF_CALL_MESSAGE: &str =
    "SELECT run_id FROM harness_runner_call WHERE session_ref=?1 AND native_mid=?2 LIMIT 1";

impl super::entries::Entry {
    pub(crate) fn runner_entry(&self) -> Option<cortexkit_role_llm_runner::display::RunnerEntry> {
        use cortexkit_role_llm_runner::display::RunnerEntry;
        // The index records ownership separately from the served body. The runner's
        // sends delivered with a tool result are user entries; only the final stand-in is an assistant.
        (self.origin == "runner" && self.role == "assistant")
            .then(|| RunnerEntry::new(RunnerEntry::HOST_STORED_NO_REPLY).expect("pinned code"))
    }
}

impl super::Store {
    /// The sweep's open-run and outstanding-send candidates, derived from committed
    /// rows so a drain can see work before the first sweep or between two visits.
    pub fn outstanding_turn_session_refs(&self) -> Result<Vec<String>, crate::Error> {
        Ok(self.db.with_read(|conn| {
            let mut query = conn.prepare_cached(
                "SELECT session_ref FROM harness_runner_run INDEXED BY harness_runner_live_run
                 WHERE json_extract(summary,'$.state') IN ('active','pending')
                 UNION
                 SELECT session_ref FROM harness_runner_send INDEXED BY harness_runner_live_send
                 WHERE json_extract(record,'$.state')='accepted'
                   AND (COALESCE(json_extract(record,'$.delivered.as'),'pending')='pending'
                        OR json_extract(record,'$.reconcile_deadline_ms') IS NOT NULL)",
            )?;
            let rows = query.query_map([], |row| row.get(0))?;
            rows.collect()
        })?)
    }

    pub(in crate::runner) fn placement_live_runs(&self) -> Result<usize, crate::Error> {
        #[cfg(any(test, feature = "test-seams"))]
        let _cost = super::super::tests_sweep_cost::work("placement live runs SQL and decode");
        Ok(self.db.with_read(|conn| {
            // Start with the partial live-run index: an idle session cannot add to the
            // count, so there's no reason to parse its record or open its own snapshot.
            let mut query = conn.prepare_cached(
                "SELECT r.summary FROM harness_runner_run r INDEXED BY harness_runner_live_run
                 CROSS JOIN harness_runner_session s ON s.session_ref=r.session_ref
                 WHERE json_extract(r.summary,'$.state') IN ('active','pending')
                   AND json_extract(r.summary,'$.lineage')=json_extract(s.record,'$.lineage')
                   AND (json_extract(s.record,'$.expired_at') IS NOT NULL OR EXISTS(
                       SELECT 1 FROM harness_runner_window w
                       WHERE w.session_ref=s.session_ref AND w.lineage=json_extract(r.summary,'$.lineage')
                   ))",
            )?;
            let mut summaries = query.query_map([], |row| row.get::<_, String>(0))?;
            summaries.try_fold(0, |count, summary| {
                // An unreadable live run must not produce a false idle report.
                let _: super::super::RunRecord = parse(&summary?, Kind::Run)?;
                Ok(count + 1)
            })
        })?)
    }
}

impl crate::runner::Runner {
    /// Check outstanding work on a recorded server, even before its sessions are attached.
    /// Include queued sends when checking whether the server is needed. Count only
    /// running work when checking whether a stopped server left an unfinished run.
    pub fn server_has_outstanding_work(
        &self,
        server: &str,
        include_queued: bool,
    ) -> Result<bool, crate::Error> {
        for reference in self.store.outstanding_turn_session_refs()? {
            let busy = self.store.sweep_facts(&reference, |tx, session| {
                let Some(session) = session.filter(|session| {
                    session
                        .content
                        .as_ref()
                        .and_then(|content| content.server())
                        == Some(server)
                }) else {
                    return Ok(false);
                };
                let (running, held) = tx.drain_counts(&session.lineage)?;
                Ok(running != 0 || (include_queued && held != 0))
            })?;
            if busy {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn session_has_unhanded_send(
        &self,
        reference: &str,
        lineage: &str,
    ) -> Result<bool, crate::Error> {
        self.store.snapshot(reference, |tx| {
            tx.drain_counts(lineage).map(|(_, queued)| queued != 0)
        })
    }
}

impl Tx<'_> {
    pub(in crate::runner) fn drain_counts(
        &self,
        lineage: &str,
    ) -> rusqlite::Result<(usize, usize)> {
        let mut active = 0;
        let mut pending = std::collections::BTreeSet::new();
        let mut runs = self.tx.prepare_cached(
            "SELECT run_id, json_extract(summary,'$.state') FROM harness_runner_run
             INDEXED BY harness_runner_live_run
             WHERE session_ref=?1 AND json_extract(summary,'$.lineage')=?2
                AND json_extract(summary,'$.state') IN ('active','pending')
                AND json_extract(summary,'$.restart.plan.going_on') IS NOT 0",
        )?;
        let rows = runs.query_map(params![self.session_ref, lineage], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        for row in rows {
            let (id, state) = row?;
            if state == "active" {
                active += 1;
            } else {
                pending.insert(id);
            }
        }
        // A production pause leaves the run indexed as active. Also respect a
        // literal paused row on an already-selected session without scanning every
        // session's old runs for a state the runner doesn't write.
        active += self
            .tx
            .prepare_cached(
                "SELECT count(*) FROM harness_runner_run
             WHERE session_ref=?1 AND json_extract(summary,'$.lineage')=?2
               AND json_extract(summary,'$.state')='paused'",
            )?
            .query_row(params![self.session_ref, lineage], |row| read_usize(row, 0))?;

        let mut sends = self.tx.prepare_cached(
            "SELECT json_extract(s.record,'$.run_id'),
                    COALESCE(d.state IN ('handed_to_host','outcome_unknown','landed'),0),
                    json_extract(s.record,'$.delivered') IS NULL AND json_type(s.record,'$.prompt') IS 'text'
             FROM harness_runner_send s INDEXED BY harness_runner_live_send
             LEFT JOIN harness_delivery d ON d.id=json_extract(s.record,'$.delivery_id')
             WHERE s.session_ref=?1 AND json_extract(s.record,'$.lineage')=?2
               AND json_extract(s.record,'$.state')='accepted'
               AND (COALESCE(json_extract(s.record,'$.delivered.as'),'pending')='pending'
                    OR json_extract(s.record,'$.reconcile_deadline_ms') IS NOT NULL)",
        )?;
        let rows = sends.query_map(params![self.session_ref, lineage], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, bool>(1)?,
                row.get::<_, bool>(2)?,
            ))
        })?;
        let mut held = 0;
        for row in rows {
            let (run, handed, unhanded_prompt) = row?;
            if handed {
                // A prompt can reach the host before observation marks its run
                // active. Count it once, even if more than one send joins it.
                active += usize::from(pending.remove(&run));
            } else if unhanded_prompt {
                held += 1;
            }
        }
        Ok((active, held))
    }
}

/// How many of a session's newest events [`Tx::controls_start`] looks through. The
/// message it looks for is the one a run is writing now, whose controls are a few per
/// call, so they lie far nearer the head than this. The bound keeps a live attach from
/// reading a long session's whole log when the start isn't there (one older than the
/// events kept, say).
pub(super) const STEP_START_SCAN: i64 = 10_000;

// The unary `+` in `=+e.mid` strips the column's TEXT affinity. Without it SQLite applies
// that affinity to the `json_extract` side, and can then use the
// `(session_ref, json_extract(...))` index on `session_ref` only, which scans every
// landing of the session.
pub(crate) const WINDOW_LANDINGS: &str = "SELECT s.record FROM harness_runner_entry e CROSS JOIN harness_runner_send s INDEXED BY harness_runner_landing_mid WHERE e.session_ref=?1 AND e.lineage=?2 AND e.origin='host' AND s.session_ref=e.session_ref AND json_extract(s.record,'$.ordered.tool_result.mid')=+e.mid AND json_extract(s.record,'$.ordered.tool_result') IS NOT NULL ORDER BY s.seq";

type CallArgsRow = (
    String,
    u64,
    String,
    u32,
    String,
    Option<(String, super::entries::Entry)>,
);

/// Call records picked by `Tx::pick_call_args`, with each one's message entry and the
/// reader needed to check it, detached from the snapshot that picked them. Host I/O must
/// finish before a writer is taken to apply the batch.
pub(crate) struct CallArgsBatch {
    rows: Vec<CallArgsRow>,
    next: Option<(String, u64)>,
    reader: std::sync::Arc<dyn super::harness_content::HarnessContent>,
    replies: Replies,
    found: std::collections::HashMap<String, Value>,
}

impl CallArgsBatch {
    /// Collect each picked call's message: the body the runner holds, or the harness's
    /// copy when its served form still has the entry's digest. The caller runs this after
    /// dropping the read snapshot.
    pub(crate) fn read(mut self) -> rusqlite::Result<Self> {
        let mids: std::collections::BTreeSet<_> = self
            .rows
            .iter()
            .filter_map(|row| {
                row.5
                    .as_ref()
                    .filter(|(_, entry)| entry.raw.is_empty())
                    .map(|(_, entry)| entry.mid.as_str())
            })
            .collect();
        let live = if mids.is_empty() {
            Default::default()
        } else {
            #[cfg(any(test, feature = "test-seams"))]
            super::count_held_body_read();
            self.reader
                .messages(&mids.into_iter().collect::<Vec<_>>())
                .map_err(|error| {
                    super::entries::refusal(super::entries::EntryError::ContentUnreadable(error))
                })?
        };
        for (_, _, mid, _, _, entry) in &self.rows {
            let Some((_, entry)) = entry else { continue };
            let body =
                if entry.raw.is_empty() {
                    match live.get(mid) {
                        Some(body) => super::harness_content::served_if_unchanged(
                            self.reader.profile(),
                            self.replies.at(entry.ordinal),
                            body,
                            &entry.entry_digest,
                        )
                        .map_err(|error| {
                            super::entries::refusal(super::entries::EntryError::ContentUnreadable(
                                error,
                            ))
                        })?,
                        None => None,
                    }
                } else {
                    Some(serde_json::from_str(&entry.raw).map_err(|error| {
                        rusqlite::Error::ToSqlConversionFailure(Box::new(error))
                    })?)
                };
            if let Some(body) = body {
                self.found.insert(mid.clone(), body);
            }
        }
        Ok(self)
    }
}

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
pub struct SendFacts {
    /// A delivery receipt names this message, even when an older send has no sender.
    pub wrote_message: bool,
    pub sender: Option<String>,
    /// The `send_id` the sender gave the send (llm-runner `send_ids`), the same value a
    /// notice of that send names.
    pub send_id: Option<String>,
    pub client_message_id: Option<String>,
    pub marks: cortexkit_role_llm_runner::message_marks::MessageMarks,
    /// The modules that replaced text of the message ([`crate::runner::SendRecord::changed_by`]).
    pub changed_by: Vec<String>,
    /// The text handed to the host, kept on receipts that have not been scrubbed.
    pub text: Option<String>,
    /// Exact UTF-8 text's SHA-256 digest on a scrubbed landed receipt.
    pub text_sha256: Option<String>,
    /// How the send was delivered once it landed (`turn`, `step` or `unknown`), when it
    /// has.
    pub delivered_as: Option<String>,
    pub(crate) reminder: bool,
}

impl SendFacts {
    /// These facts of `message`, or, for a message no send wrote that is this module's own
    /// prompt after a restart, the marks of a notice of this module: it is nobody's words.
    pub(crate) fn or_own_prompt(mut self, harness: &str, message: &Value) -> Self {
        if !self.wrote_message
            && harness == crate::runner::host::OPENCODE2
            && super::entry_codec::opencode2::is_resume_prompt(message)
        {
            self.sender = Some(crate::MODULE_ID.to_owned());
            self.marks.notice = true;
        }
        self
    }

    /// The digest of the text handed to the host: the recorded one, or on a receipt that still
    /// has its text the digest of that. A scrubbed receipt's text is empty.
    pub(crate) fn sent_text_sha256(&self) -> Option<String> {
        let recorded = self.text_sha256.clone();
        recorded.or_else(|| self.text.as_deref().map(delivery_text_sha256))
    }

    pub(crate) fn from_delivery(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        let sender: Option<String> = row.get(0)?;
        let marks: Option<String> = row.get(2)?;
        let record_key: Option<String> = row.get(3)?;
        Ok(Self {
            wrote_message: true,
            // The record may predate stored senders. Only name a send when its
            // sender is known, and use that caller's own key, as notices do.
            send_id: record_key
                .filter(|_| sender.is_some())
                .map(|key| crate::runner::notices::caller_send_id(&key)),
            sender,
            client_message_id: row.get(1)?,
            marks: marks
                .map(|marks| decode(&marks))
                .transpose()?
                .unwrap_or_default(),
            text: row.get(4)?,
            delivered_as: row.get(5)?,
            text_sha256: row.get(6)?,
            changed_by: row
                .get::<_, Option<String>>(7)?
                .map(|modules| decode(&modules))
                .transpose()?
                .unwrap_or_default(),
            reminder: false,
        })
    }

    /// The facts of a message that `sends` wrote together: the first one's, and every module
    /// that changed one of them. What rode a tool's result in the message isn't part of its
    /// words.
    pub(crate) fn of_message(sends: Vec<Self>) -> Option<Self> {
        let rides = cortexkit_role_llm_runner::delivery_order::Mode::ToolResult.as_str();
        let mut changed_by: Vec<String> = Vec::new();
        let words = sends
            .iter()
            .filter(|send| send.delivered_as.as_deref() != Some(rides));
        for module in words.flat_map(|send| &send.changed_by) {
            if !changed_by.contains(module) {
                changed_by.push(module.clone());
            }
        }
        let first = sends.into_iter().next()?;
        Some(Self {
            changed_by,
            ..first
        })
    }

    fn from_import(delivery: crate::runner_snapshot::display::Delivery) -> Self {
        Self {
            wrote_message: true,
            sender: delivery.sender,
            send_id: delivery.send_id,
            client_message_id: delivery.client_message_id,
            marks: delivery.marks,
            text: None,
            text_sha256: delivery.text_sha256,
            delivered_as: delivery.delivered_as,
            changed_by: delivery.changed_by,
            reminder: false,
        }
    }
}

#[cfg(any(test, feature = "test-seams"))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Cost {
    /// Array order is send, run, call.
    pub decoded: [u64; 3],
    pub encoded: [u64; 3],
    pub written: [u64; 3],
    pub view_decoded_bytes: u64,
    pub view_encoded_bytes: u64,
}
#[cfg(any(test, feature = "test-seams"))]
thread_local! { static COST: std::cell::Cell<Cost> = const { std::cell::Cell::new(Cost { decoded:[0;3],encoded:[0;3],written:[0;3],view_decoded_bytes:0,view_encoded_bytes:0 }) }; }
#[cfg(any(test, feature = "test-seams"))]
pub fn take_cost() -> Cost {
    COST.replace(Cost::default())
}

pub(super) fn decoded(kind: Kind) {
    #[cfg(any(test, feature = "test-seams"))]
    {
        COST.with(|cell| {
            let mut cost = cell.get();
            cost.decoded[kind as usize] += 1;
            cell.set(cost);
        });
        crate::step_cost::add(|cost| cost.metadata_decoded[kind as usize] += 1);
    }
    #[cfg(not(any(test, feature = "test-seams")))]
    let _ = kind;
}
pub(super) fn encoded(kind: Kind) {
    #[cfg(any(test, feature = "test-seams"))]
    {
        COST.with(|cell| {
            let mut cost = cell.get();
            cost.encoded[kind as usize] += 1;
            cell.set(cost);
        });
        crate::step_cost::add(|cost| cost.metadata_encoded[kind as usize] += 1);
    }
    #[cfg(not(any(test, feature = "test-seams")))]
    let _ = kind;
}
pub(super) fn written(kind: Kind) {
    #[cfg(any(test, feature = "test-seams"))]
    {
        COST.with(|cell| {
            let mut cost = cell.get();
            cost.written[kind as usize] += 1;
            cell.set(cost);
        });
        crate::step_cost::add(|cost| cost.metadata_written[kind as usize] += 1);
    }
    #[cfg(not(any(test, feature = "test-seams")))]
    let _ = kind;
}
fn parse<T: DeserializeOwned>(raw: &str, kind: Kind) -> rusqlite::Result<T> {
    #[cfg(any(test, feature = "test-seams"))]
    super::super::tests_sweep_cost::decoded(std::any::type_name::<T>(), raw.len());
    decoded(kind);
    decode(raw)
}

pub(super) fn view_decoded(bytes: usize) {
    #[cfg(any(test, feature = "test-seams"))]
    {
        COST.with(|cell| {
            let mut cost = cell.get();
            cost.view_decoded_bytes += bytes as u64;
            cell.set(cost);
        });
        crate::step_cost::add(|cost| cost.view_decoded_bytes += bytes as u64);
    }
    #[cfg(not(any(test, feature = "test-seams")))]
    let _ = bytes;
}
pub(super) fn view_encoded(bytes: usize) {
    #[cfg(any(test, feature = "test-seams"))]
    {
        COST.with(|cell| {
            let mut cost = cell.get();
            cost.view_encoded_bytes += bytes as u64;
            cell.set(cost);
        });
        crate::step_cost::add(|cost| cost.view_encoded_bytes += bytes as u64);
    }
    #[cfg(not(any(test, feature = "test-seams")))]
    let _ = bytes;
}

/// The kind of the imported display fact that names who changed a message.
pub(crate) const CHANGED_BY: &str = "changed_by";

/// The columns that [`SendFacts::from_delivery`] reads, with room for one more behind them.
macro_rules! send_facts {
    () => {
        "SELECT COALESCE(json_extract(s.record,'$.sender'),json_extract(s.record,'$.ordered.sender')), \
         json_extract(s.record,'$.client_message_id'), json_extract(s.record,'$.marks'), \
         json_extract(s.record,'$.send_id'), json_extract(d.receipt,'$.request.text'), \
         json_extract(s.record,'$.delivered.as'), json_extract(d.receipt,'$.request.text_sha256'), \
         json_extract(s.record,'$.changed_by'), "
    };
}

/// [`Tx::message_send_facts`]'s query: the send behind the delivery that wrote `?2`,
/// found from that delivery, as [`DELIVERED_MESSAGE`] is. Driven from the sends instead,
/// it reads every send of the session for each message.
pub(crate) const MESSAGE_SEND_FACTS: &str = concat!(
    send_facts!(),
    "json_extract(s.record,'$.reminder') \
     FROM harness_delivery d INDEXED BY harness_delivery_message \
     CROSS JOIN harness_runner_send s INDEXED BY harness_runner_send_delivery \
     WHERE json_extract(d.receipt,'$.host_metadata.message_id')=?2 \
      AND s.session_ref=?1 AND json_extract(s.record,'$.delivery_id')=+d.id"
);

/// [`Tx::landed_send`]'s query: one send by its key, and its delivery by that send.
const LANDED_SEND: &str = concat!(
    send_facts!(),
    "json_extract(d.receipt,'$.host_metadata.message_id') \
     FROM harness_runner_send s CROSS JOIN harness_delivery d \
     WHERE s.session_ref=?1 AND s.send_id=?2 AND d.id=json_extract(s.record,'$.delivery_id')"
);

/// Start with unresolved receipts, not all the sends ever made in this session.
/// The unary plus preserves the indexed JSON lookup as in [`DELIVERED_MESSAGE`].
pub(crate) const IN_FLIGHT_SENDS: &str = "SELECT json_extract(s.record,'$.send_id'), d.id
    FROM harness_delivery d INDEXED BY harness_delivery_in_flight
    CROSS JOIN harness_runner_send s INDEXED BY harness_runner_send_delivery
    WHERE d.state IN ('handed_to_host','outcome_unknown')
      AND s.session_ref=?1 AND json_extract(s.record,'$.delivery_id')=+d.id
    ORDER BY s.seq";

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
/// The sixth is the send's `speaks_for` mark as stored (JSON), on every record that has
/// one, however old: the mark has been kept since sends could carry it. The last says
/// whether an app sent the message for a person.
pub(crate) const DELIVERED_MESSAGE: &str =
    "SELECT json_extract(d.receipt,'$.host_metadata.message_id'), \
     COALESCE(json_extract(s.record,'$.sender'),json_extract(s.record,'$.ordered.sender')), \
     json_extract(s.record,'$.ordered.template'), \
     COALESCE(json_extract(s.record,'$.marks.keep'),0), \
     COALESCE(json_extract(s.record,'$.marks.notice'),0) \
     AND COALESCE(json_extract(s.record,'$.notice_maps'),0), \
     json_extract(s.record,'$.marks.speaks_for'), \
     json_extract(s.record,'$.client_message_id') IS NOT NULL \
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

    /// Walk back to the last routed limits, but not past a run on another model.
    pub(crate) fn previous_routed_limits(
        &self,
        lineage: &str,
        before: Option<&str>,
        provider: &str,
        model: &str,
        switched_at: Option<u64>,
    ) -> rusqlite::Result<Option<crate::runner::run_params::RoutedLimits>> {
        let switched_at = switched_at.map(|ms| i64::try_from(ms).unwrap_or(i64::MAX));
        let limits: Option<String> = self.tx.query_row(
            "SELECT CASE WHEN json_extract(summary,'$.model.provider')=?4
                          AND json_extract(summary,'$.model.model')=?5
                          AND (?6 IS NULL OR json_extract(summary,'$.started_at')>=?6)
                         THEN json_extract(summary,'$.routed_limits') END
             FROM harness_runner_run
             WHERE session_ref=?1 AND json_extract(summary,'$.lineage')=?2
               AND seq < COALESCE((SELECT seq FROM harness_runner_run WHERE session_ref=?1 AND run_id=?3), 9223372036854775807)
               AND json_extract(summary,'$.state') IS NOT 'retracted'
               AND (json_type(summary,'$.routed_limits')='object'
                    OR json_extract(summary,'$.model.provider') IS NOT ?4
                    OR json_extract(summary,'$.model.model') IS NOT ?5)
             ORDER BY seq DESC LIMIT 1",
            params![self.session_ref, lineage, before, provider, model, switched_at],
            |row| row.get::<_, Option<String>>(0),
        ).optional()?.flatten();
        limits.map(|limits| parse(&limits, Kind::Run)).transpose()
    }

    fn store_payload(&self, id: &str, mut value: Value) -> rusqlite::Result<()> {
        self.notice_runs.borrow_mut().insert(id.to_owned());
        let object = value.as_object_mut().ok_or(rusqlite::Error::InvalidQuery)?;
        object.remove("calls");
        object.remove("steers");
        object.remove("call_cursors");
        object.insert("calls_external".into(), json!(true));
        encoded(Kind::Run);
        if value["state"]
            .as_str()
            .is_some_and(|state| !matches!(state, "pending" | "active"))
        {
            let (previous, ended_at, error) = self.tx.prepare_cached("SELECT json_extract(summary,'$.state'),CAST(json_extract(summary,'$.ended_at') AS INTEGER),CAST(json_extract(summary,'$.error') AS TEXT) FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2")?
                .query_row(params![self.session_ref, id],
                |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, Option<i64>>(1)?, row.get::<_, Option<String>>(2)?)),
            ).optional()?.unwrap_or_default();
            // Rewriting an already ended run is not another ending. Keep the first
            // transition's order, but use its final error if this transaction rewrites it.
            if super::super::causes::enabled() && value.get("causes").is_none() {
                super::super::causes::seal_run(self, id, &mut value);
            }
            if previous
                .as_deref()
                .is_none_or(|state| matches!(state, "pending" | "active"))
            {
                self.owe_terminal_budget_release(id, &value)?;
                self.owe_terminal_card_withdrawal(id, &value)?;
                crate::routing::account_release::keep_terminal_pause(
                    self.tx,
                    self.session_ref,
                    id,
                )?;
                let mut endings = self.new_endings.borrow_mut();
                if !endings.iter().any(|ended| ended == id) {
                    endings.push(id.to_owned());
                }
            } else {
                // `json_extract` gives an object as its JSON and a string as its bare text.
                let error = error
                    .map(|text| decode(&text).unwrap_or(Value::String(text)))
                    .unwrap_or_default();
                if previous.as_deref() != value["state"].as_str()
                    || ended_at.and_then(|at| u64::try_from(at).ok()) != value["ended_at"].as_u64()
                    || error != value["error"]
                {
                    self.turns_reread.set(true);
                }
            }
        }
        let raw = encode(&value)?;
        // The caller can hold a snapshot from before intake stored the first reply.
        // A later run-state write must not erase or replace that reference.
        self.tx.prepare_cached("INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary)
             VALUES (?1,?2,COALESCE((SELECT seq FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2),
               (SELECT COALESCE(MAX(seq),0)+1 FROM harness_runner_run WHERE session_ref=?1)),?3,?3)
             ON CONFLICT(session_ref,run_id) DO UPDATE SET
               record=CASE WHEN json_extract(record,'$.first_reply') IS NULL THEN excluded.record
                 ELSE json_set(excluded.record,'$.first_reply',json_extract(record,'$.first_reply')) END,
                summary=json_patch(
                  CASE WHEN json_extract(summary,'$.first_reply') IS NULL THEN excluded.summary
                    ELSE json_set(excluded.summary,'$.first_reply',json_extract(summary,'$.first_reply')) END,
                  json_object('open_account_questions',json_extract(summary,'$.open_account_questions')))")?
                     .execute(params![self.session_ref, id, raw],
        )?;
        written(Kind::Run);
        if value["state"] != "pending" {
            if let Some(send_id) = value["send_id"].as_str().filter(|id| !id.is_empty()) {
                self.clear_send_wait_for_run(send_id, id)?;
            }
        }
        // Release the run's account admissions only after the terminal state commits.
        // Collecting here covers completion, cancellation, history lineage changes
        // and host shutdown, regardless of which runner path ends the run. How it ended
        // goes along, so routing can hear of a transient provider failure first.
        if let Some(state) = value["state"]
            .as_str()
            .filter(|state| !matches!(*state, "pending" | "active"))
        {
            // Every run ending uses this write, including cancellation and host loss.
            // Retire the promotion marker with its successor, not during intake.
            if let Some(send_id) = value["send_id"].as_str().filter(|id| !id.is_empty()) {
                let cleared = self.tx.prepare_cached("UPDATE harness_runner_send SET record=json_remove(record,'$.ordered.pi_resume')
                     WHERE session_ref=?1 AND send_id=?2 AND json_extract(record,'$.run_id')=?3
                       AND json_type(record,'$.ordered.pi_resume')='object'")?
                           .execute(params![self.session_ref, send_id, id],
                )?;
                if cleared != 0 {
                    self.notice_sends.borrow_mut().insert(send_id.to_owned());
                }
            }
            if let Some(content) = self.content {
                content.folds.forget_run(self.session_ref, id);
            }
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

    /// Routing hears how run `id` ended from `error`, the error its host reported, though
    /// the run's record now carries the error the runner built from the run's account
    /// event in its place. What routing is told at a run's end (a backoff after a
    /// transient failure or an unreported rate limit, a refused API key) was always read
    /// from the host's error, and building the caller's error from routing's own answer
    /// must not change that. Call after the run's terminal record is written.
    pub(crate) fn end_for_routing(&self, id: &str, error: Value) {
        if let Some(end) = self.finished_runs.borrow_mut().get_mut(id) {
            end.error = Some(error);
        }
    }

    /// Release admissions after the pause commits, without recording a run ending.
    pub(crate) fn plan_pause_for_routing(
        &self,
        id: &str,
        now: u64,
        error: Option<Value>,
    ) -> rusqlite::Result<()> {
        // A prepaid continuation is a question about this very admission. Releasing it
        // at the pause would make the retry request a second reservation.
        if self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_routing_admissions
            WHERE session_ref=?1 AND run_id=?2 AND json_extract(account,'$.prepaid') IS NOT NULL)",
            rusqlite::params![self.session_ref, id],
            |row| row.get::<_, bool>(0),
        )? {
            return Ok(());
        }
        self.finished_runs.borrow_mut().insert(
            id.to_owned(),
            crate::routing::RunEnd {
                state: "error".to_owned(),
                error,
                ended_at_ms: Some(now),
            },
        );
        Ok(())
    }

    pub fn put_run_state(&self, id: &str, run: &crate::runner::RunRecord) -> rusqlite::Result<()> {
        debug_assert!(
            run.calls.is_empty(),
            "live run state must not hydrate calls"
        );
        let newly_completed = run.state == "completed"
            && self
                .run::<crate::runner::RunRecord>(id)?
                .is_none_or(|stored| stored.state != "completed");
        self.store_payload(
            id,
            serde_json::to_value(run)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?,
        )?;
        for send in &run.steers {
            self.join_run(id, send)?;
        }
        // A run that completes with no assistant row of its host's still names an answer,
        // as llm-runner §6 requires of every completed run: an empty assistant entry,
        // marked `runner_entry` so readers tell it from a model's own empty reply.
        if newly_completed && !self.names_final_assistant(run)? {
            let session = self
                .session::<crate::runner::SessionRecord>()?
                .ok_or(rusqlite::Error::InvalidQuery)?;
            // The empty answer and the terminal run commit together. A failed entry write
            // leaves the run active rather than exposing a completed result with no answer.
            self.record_final_assistant(&session, run)?;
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
            let old = self.tx.prepare("SELECT slot,native_mid,tool_call_id,json_extract(record,'$.cut_cause') FROM harness_runner_call WHERE session_ref=?1 AND run_id=?2")?
                .query_map(params![self.session_ref,id], |row| Ok((read_usize(row, 0)?,
                    (row.get::<_,String>(1)?, row.get::<_,String>(2)?, row.get::<_,Option<String>>(3)?))))?
                .collect::<rusqlite::Result<std::collections::BTreeMap<_,_>>>()?;
            let removed = self.tx.execute(
                "DELETE FROM harness_runner_call WHERE session_ref=?1 AND run_id=?2",
                params![self.session_ref, id],
            )?;
            for _ in 0..removed {
                written(Kind::Call);
            }
            for (slot, call) in calls.iter().enumerate() {
                let numbered=self.tx.query_row("SELECT mid FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",params![self.session_ref,value["lineage"].as_str(),optional_sql_i64(call["ordinal"].as_u64())?],|row| row.get::<_,String>(0)).optional()?;
                let mut call = if numbered.is_some() {
                    stored_call(call)
                } else {
                    call.clone()
                };
                let mid = numbered
                    .or_else(|| old.get(&slot).map(|(mid, _, _)| mid.clone()))
                    .unwrap_or_else(|| format!("legacy:{id}:{slot}"));
                if let Some((old_mid, old_id, Some(cause))) = old.get(&slot) {
                    if old_mid == &mid && call["tool_call_id"] == *old_id {
                        call["cut_cause"] = json!(cause);
                    }
                }
                let position = call["position"].as_u64().unwrap_or(slot as u64);
                encoded(Kind::Call);
                self.tx.execute("INSERT INTO harness_runner_call(session_ref,run_id,slot,native_mid,position,tool_call_id,outcome,record) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",params![self.session_ref,id,sql_i64(slot)?,mid,sql_i64(position)?,call["tool_call_id"].as_str().unwrap_or_default(),call["outcome"].as_str().unwrap_or("pending"),encode(&call)?])?;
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
            // Replacement numbers the first occurrence of each send from zero.
            // Append-only joins still use the stored sequence of the existing rows.
            let mut seen = BTreeSet::new();
            let sends: Vec<_> = steers
                .iter()
                .filter_map(Value::as_str)
                .filter(|send| seen.insert(*send))
                .collect();
            if !sends.is_empty() {
                let added = self.tx.prepare_cached(
                    "INSERT OR IGNORE INTO harness_runner_run_steer(session_ref,run_id,seq,send_id)
                     SELECT ?1,?2,key,value FROM json_each(?3) ORDER BY key",
                )?.execute(params![self.session_ref, id, encode(&sends)?])?;
                for _ in 0..added {
                    written(Kind::Run);
                }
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
                self.tx.execute("INSERT INTO harness_runner_call_cursor(session_ref,run_id,cursor,offset) VALUES (?1,?2,?3,?4)",params![self.session_ref,id,cursor,optional_sql_i64(offset.as_u64())?])?;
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
        self.tx
            .prepare_cached(
                "DELETE FROM harness_runner_live_call WHERE session_ref=?1 AND native_mid=?2",
            )?
            .execute(params![self.session_ref, mid])?;
        Ok(())
    }

    /// A host's intake could leave a live row behind once its reply was indexed: Pi's
    /// event intake recreated them, and an OpenCode 2 reply taken in by a later pass kept
    /// them. Remove only redundant rows on ended runs; an active run or an unstored reply
    /// may still need its live row.
    pub(in crate::runner) fn prune_stored_live_calls(&self) -> rusqlite::Result<()> {
        self.tx.execute(
            &format!(
                "DELETE FROM harness_runner_live_call WHERE session_ref=?1
                 AND EXISTS (SELECT 1 FROM harness_runner_run r WHERE r.session_ref=?1
                             AND r.run_id=harness_runner_live_call.run_id
                             AND json_extract(r.summary,'$.state') IN ({ENDED_RUN_STATES}))
                 AND EXISTS (SELECT 1 FROM harness_runner_message_index m WHERE m.session_ref=?1
                             AND m.mid=harness_runner_live_call.native_mid)"
            ),
            [self.session_ref],
        )?;
        Ok(())
    }

    /// Whether any source is still in flight for a run boundary: a live tool call of a
    /// run that hasn't ended. A row left on an ended run is no call in flight, whether
    /// or not its reply was ever taken in.
    pub(crate) fn sources_in_flight(&self) -> rusqlite::Result<bool> {
        self.tx.query_row(
            &format!(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_live_call l WHERE l.session_ref=?1
                 AND {})",
                live_call_run_open()
            ),
            [self.session_ref],
            |row| row.get(0),
        )
    }

    pub(crate) fn source_retired(&self, mid: &str) -> rusqlite::Result<bool> {
        self.tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM harness_runner_retired_source WHERE session_ref=?1 AND mid=?2)")?.query_row(params![self.session_ref,mid],|row|row.get(0))
    }

    pub fn live_tool_ids(&self, run: &str) -> rusqlite::Result<Vec<(String, String)>> {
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
        // SQLite needs the live index's full predicate even for this narrower subset.
        self.tx.prepare("SELECT native_mid FROM harness_runner_call INDEXED BY harness_runner_call_live
                         WHERE session_ref=?1 AND outcome IN ('pending','indeterminate') AND outcome='pending'")?
            .query_map([self.session_ref], |row| row.get(0))?.collect()
    }

    /// Where each of a run's calls sits, in slot order: the message that holds it and
    /// its position among that message's tool calls.
    pub(crate) fn call_places(&self, run_id: &str) -> rusqlite::Result<Vec<(String, u32)>> {
        self.tx
            .prepare("SELECT native_mid, position FROM harness_runner_call WHERE session_ref=?1 AND run_id=?2 ORDER BY slot")?
            .query_map(params![self.session_ref, run_id], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
    }

    /// Whether run `run_id`'s calls and cursors are kept in rows of their own. A record
    /// written by a much older build holds them itself: [`Self::run`] reads both kinds.
    pub(crate) fn keeps_calls_apart(&self, run_id: &str) -> rusqlite::Result<bool> {
        Ok(self
            .tx
            .prepare_cached(
                "SELECT json_extract(record,'$.calls_external') IS 1 FROM harness_runner_run
                 WHERE session_ref=?1 AND run_id=?2",
            )?
            .query_row(params![self.session_ref, run_id], |row| row.get(0))
            .optional()?
            .unwrap_or(false))
    }

    /// At most `limit` of a run's recorded calls from the `start`th on, where each sits (as
    /// [`Self::call_places`] says), and how many calls the run has recorded. Only the calls
    /// given are read. A run's slots are given out from 0 and none is ever taken away alone,
    /// so a call's slot is its place in the list.
    #[allow(clippy::type_complexity)]
    pub(crate) fn call_page(
        &self,
        run_id: &str,
        start: usize,
        limit: usize,
    ) -> rusqlite::Result<(
        Vec<cortexkit_role_llm_runner::tool_calls::RunToolCall>,
        Vec<(String, u32)>,
        usize,
    )> {
        let recorded = self
            .tx
            .prepare_cached(
                "SELECT COALESCE(MAX(slot)+1,0) FROM harness_runner_call WHERE session_ref=?1 AND run_id=?2",
            )?
            .query_row(params![self.session_ref, run_id], |row| read_usize(row, 0))?;
        let (mut calls, mut places) = (Vec::new(), Vec::new());
        let mut query = self.tx.prepare_cached(
            "SELECT record, native_mid, position FROM harness_runner_call
             WHERE session_ref=?1 AND run_id=?2 AND slot>=?3 ORDER BY slot LIMIT ?4",
        )?;
        let mut rows = query.query(params![
            self.session_ref,
            run_id,
            sql_i64(start)?,
            sql_i64(limit)?
        ])?;
        while let Some(row) = rows.next()? {
            calls.push(parse(&row.get::<_, String>(0)?, Kind::Call)?);
            places.push((row.get(1)?, row.get(2)?));
        }
        Ok((calls, places, recorded))
    }

    /// Whether run `run_id` has recorded a call of message `mid`.
    pub(crate) fn records_call_of(&self, run_id: &str, mid: &str) -> rusqlite::Result<bool> {
        self.tx
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_call
                 WHERE session_ref=?1 AND run_id=?2 AND native_mid=?3)",
            )?
            .query_row(params![self.session_ref, run_id, mid], |row| row.get(0))
    }

    /// Where the page after `cursor` of run `run`'s calls begins, if that cursor was given.
    pub(crate) fn call_cursor(&self, run: &str, cursor: &str) -> rusqlite::Result<Option<usize>> {
        self.tx
            .query_row(
                "SELECT offset FROM harness_runner_call_cursor
                 WHERE session_ref=?1 AND run_id=?2 AND cursor=?3",
                params![self.session_ref, run, cursor],
                |row| read_usize(row, 0),
            )
            .optional()
    }

    /// The cursor already given for the page of run `run`'s calls that begins at `offset`.
    pub(crate) fn call_cursor_at(
        &self,
        run: &str,
        offset: usize,
    ) -> rusqlite::Result<Option<String>> {
        self.tx
            .query_row(
                "SELECT cursor FROM harness_runner_call_cursor
                 WHERE session_ref=?1 AND run_id=?2 AND offset=?3 ORDER BY cursor LIMIT 1",
                params![self.session_ref, run, sql_i64(offset)?],
                |row| row.get(0),
            )
            .optional()
    }

    pub(crate) fn put_call_cursor(
        &self,
        run: &str,
        cursor: &str,
        offset: usize,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_call_cursor(session_ref,run_id,cursor,offset) VALUES (?1,?2,?3,?4)",
            params![self.session_ref, run, cursor, sql_i64(offset)?],
        )?;
        written(Kind::Call);
        Ok(())
    }

    /// Pick one page of call records that still hold their arguments, in (run, slot)
    /// order, for [`Self::release_call_args`].
    pub(crate) fn pick_call_args(
        &self,
        after: Option<(String, u64)>,
        limit: usize,
    ) -> rusqlite::Result<CallArgsBatch> {
        let (run, slot) = after.unwrap_or_default();
        let rows: Vec<(String, u64, String, u32, String)> = self
            .tx
            .prepare(
                "SELECT run_id, slot, native_mid, position, record FROM harness_runner_call
                 WHERE session_ref=?1 AND COALESCE(json_type(record,'$.args'),'null') <> 'null'
                   AND (run_id, slot) > (?2, ?3)
                 ORDER BY run_id, slot LIMIT ?4",
            )?
            .query_map(
                params![self.session_ref, run, sql_i64(slot)?, limit as i64],
                |row| {
                    Ok((
                        row.get(0)?,
                        read_u64(row, 1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )?
            .collect::<rusqlite::Result<_>>()?;
        let next = (rows.len() == limit)
            .then(|| rows.last().map(|row| (row.0.clone(), row.1)))
            .flatten();
        let mut picked = Vec::new();
        for (run_id, slot, mid, position, raw) in rows {
            let lineage: Option<String> = self
                .tx
                .query_row(
                    "SELECT lineage FROM harness_runner_entry WHERE session_ref=?1 AND mid=?2 LIMIT 1",
                    params![self.session_ref, mid],
                    |row| row.get(0),
                )
                .optional()?;
            let entry = match lineage {
                Some(lineage) => self.tx.query_row(
                    &format!("SELECT {} FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND mid=?3", super::entries::COLUMNS),
                    params![self.session_ref, lineage, mid], super::entries::extract)
                    .optional()?.map(|entry| (lineage, entry)),
                None => None,
            };
            picked.push((run_id, slot, mid, position, raw, entry));
        }
        Ok(CallArgsBatch {
            rows: picked,
            next,
            reader: self.content_reader()?,
            replies: self.replies()?,
            found: Default::default(),
        })
    }

    /// Drop the arguments of each picked call whose record and entry are unchanged since
    /// the pick and whose numbered message, digest-checked, has the same arguments at the
    /// call's position; the rest keep them. Records written before calls stopped keeping
    /// arguments are released this way. A row that changed since the pick is skipped and
    /// sets `changed`.
    pub(crate) fn release_call_args(
        &self,
        codec: &dyn super::entry_codec::EntryCodec,
        batch: CallArgsBatch,
    ) -> rusqlite::Result<super::entries::Released> {
        let CallArgsBatch {
            rows, next, found, ..
        } = batch;
        let (mut released, mut kept, mut changed) = (0, 0, false);
        for (run_id, slot, mid, position, raw, entry) in rows {
            let same_record: bool = self.tx.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_call
                WHERE session_ref=?1 AND run_id=?2 AND slot=?3 AND record=?4 AND native_mid=?5 AND position=?6)",
                params![self.session_ref, run_id, sql_i64(slot)?, raw, mid, position], |r| r.get(0))?;
            let same_entry = match &entry {
                Some((lineage, entry)) => self.tx.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_entry
                    WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3 AND mid=?4 AND entry_digest=?5 AND COALESCE(raw,'')=?6)",
                    params![self.session_ref, lineage, sql_i64(entry.ordinal)?, mid, entry.entry_digest, entry.raw], |r| r.get(0))?,
                None => true,
            };
            if !same_record || !same_entry {
                changed = true;
                continue;
            }
            let mut record: Value = parse(&raw, Kind::Call)?;
            let same = found
                .get(&mid)
                .and_then(|message| codec.tool_call_at(message, position as usize))
                .is_some_and(|call| call.input == record["args"]);
            if !same {
                kept += 1;
                continue;
            }
            record["args"] = Value::Null;
            self.tx.execute(
                "UPDATE harness_runner_call SET record=?4 WHERE session_ref=?1 AND run_id=?2 AND slot=?3",
                params![self.session_ref, run_id, sql_i64(slot)?, encode(&record)?],
            )?;
            written(Kind::Call);
            released += 1;
        }
        Ok(super::entries::Released {
            next,
            released,
            kept,
            changed,
            retexted: 0,
        })
    }

    pub(crate) fn upsert_call(
        &self,
        id: &str,
        mid: &str,
        call: &cortexkit_role_llm_runner::tool_calls::RunToolCall,
    ) -> rusqlite::Result<bool> {
        let position = call.position.unwrap_or(0);
        let old=self.tx.prepare_cached("SELECT slot,outcome FROM harness_runner_call WHERE session_ref=?1 AND run_id=?2 AND native_mid=?3 AND position=?4")?.query_row(params![self.session_ref,id,mid,position],|row| Ok((read_u64(row, 0)?,row.get::<_,String>(1)?))).optional()?;
        if old.is_some() {
            decoded(Kind::Call);
        }
        let slot=match &old { Some((slot,_)) => *slot, None => self.tx.prepare_cached("SELECT COALESCE(MAX(slot)+1,0) FROM harness_runner_call WHERE session_ref=?1 AND run_id=?2")?.query_row(params![self.session_ref,id],|row| read_u64(row, 0))? };
        encoded(Kind::Call);
        let call_record = serde_json::to_value(call)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        let call_record = if self.message_assignment(mid)?.is_some() {
            stored_call(&call_record)
        } else {
            call_record
        };
        self.tx.prepare_cached("INSERT INTO harness_runner_call(session_ref,run_id,slot,native_mid,position,tool_call_id,outcome,record) VALUES (?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(session_ref,run_id,slot) DO UPDATE SET native_mid=excluded.native_mid,position=excluded.position,tool_call_id=excluded.tool_call_id,outcome=excluded.outcome,record=excluded.record")?.execute(params![self.session_ref,id,sql_i64(slot)?,mid,position,call.tool_call_id,call.outcome,encode(&call_record)?])?;
        written(Kind::Call);
        Ok(
            !matches!(call.outcome.as_str(), "pending" | "indeterminate")
                && old.is_none_or(|(_, outcome)| {
                    matches!(outcome.as_str(), "pending" | "indeterminate")
                }),
        )
    }

    /// Keep a host-confirmed pre-dispatch refusal beside the call without changing the
    /// stored host message. Older readers ignore this optional member of the record.
    pub(crate) fn mark_cut_call(
        &mut self,
        run: &str,
        mid: &str,
        id: &str,
        hard_stop: bool,
    ) -> rusqlite::Result<()> {
        let cause = if hard_stop {
            "output_limit"
        } else {
            super::super::cut_steps::INCOMPLETE
        };
        let changed = self.tx.execute(
            "UPDATE harness_runner_call SET outcome='not_executed',
                record=json_set(json_remove(record,'$.dispatched_to'),'$.outcome','not_executed','$.cut_cause',?5)
             WHERE session_ref=?1 AND run_id=?2 AND native_mid=?3 AND tool_call_id=?4",
            params![self.session_ref, run, mid, id, cause],
        )?;
        if changed == 0 {
            // For a host with separate result rows the ordinary call projection is
            // rebuilt on read. Only this additional fact needs to be kept here.
            let slot: u64 = self.tx.query_row(
                "SELECT COALESCE(MAX(slot)+1,0) FROM harness_runner_call WHERE session_ref=?1 AND run_id=?2",
                params![self.session_ref, run], |row| read_u64(row, 0),
            )?;
            let call = serde_json::json!({"tool_call_id":id,"name":"","args":null,
                "ordinal":0,"outcome":"not_executed","cut_cause":cause});
            self.tx.execute(
                "INSERT INTO harness_runner_call(session_ref,run_id,slot,native_mid,position,tool_call_id,outcome,record)
                 VALUES (?1,?2,?3,?4,?3,?5,'not_executed',?6)",
                params![self.session_ref, run, sql_i64(slot)?, mid, id, encode(&call)?],
            )?;
        }
        written(Kind::Call);
        self.annotate_cut_control(mid, id, cause);
        Ok(())
    }

    pub(crate) fn cut_calls_of(
        &self,
        run: &str,
        mid: Option<&str>,
    ) -> rusqlite::Result<std::collections::BTreeMap<(String, String), String>> {
        self.tx.prepare_cached(
            "SELECT native_mid,tool_call_id,json_extract(record,'$.cut_cause')
             FROM harness_runner_call WHERE session_ref=?1 AND run_id=?2
                AND (?3 IS NULL OR native_mid=?3) AND json_extract(record,'$.cut_cause') IS NOT NULL",
        )?.query_map(params![self.session_ref, run, mid], |row| {
            Ok(((row.get(0)?, row.get(1)?), row.get(2)?))
        })?.collect()
    }

    pub(crate) fn cut_cause_of(&self, mid: &str, id: &str) -> rusqlite::Result<Option<String>> {
        self.tx
            .query_row(
                "SELECT json_extract(record,'$.cut_cause') FROM harness_runner_call
             WHERE session_ref=?1 AND native_mid=?2 AND tool_call_id=?3
               AND json_extract(record,'$.cut_cause') IS NOT NULL LIMIT 1",
                params![self.session_ref, mid, id],
                |row| row.get(0),
            )
            .optional()
    }
    /// Include runs from earlier lineages: a stored call can still name one of them.
    pub(crate) fn session_has_submit_run(&self) -> rusqlite::Result<bool> {
        self.tx
            .prepare_cached(SESSION_HAS_SUBMIT_RUN)?
            .query_row([self.session_ref], |row| row.get(0))
    }

    /// The run whose calls include one made in message `mid`, as intake recorded it when
    /// it took the message in ([`Tx::upsert_call`]), or `None` when intake recorded no
    /// call of that message. A run's recorded calls outlive an undo that removes their
    /// message, so this still answers for a message that is gone.
    pub(crate) fn run_of_call_message(&self, mid: &str) -> rusqlite::Result<Option<String>> {
        self.tx
            .prepare_cached(RUN_OF_CALL_MESSAGE)?
            .query_row(params![self.session_ref, mid], |row| row.get(0))
            .optional()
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
    pub fn live_sends<T: DeserializeOwned>(&self) -> rusqlite::Result<Vec<T>> {
        self.record_rows("SELECT record FROM harness_runner_send WHERE session_ref=?1 AND json_extract(record,'$.lineage')=(SELECT json_extract(record,'$.lineage') FROM harness_runner_session WHERE session_ref=?1) AND json_extract(record,'$.state')='accepted' AND (COALESCE(json_extract(record,'$.delivered.as'),'pending')='pending' OR json_extract(record,'$.reconcile_deadline_ms') IS NOT NULL) ORDER BY seq",Kind::Send)
    }
    /// [`Self::live_sends`] of every lineage, not only the current one.
    pub(crate) fn unsettled_sends<T: DeserializeOwned>(&self) -> rusqlite::Result<Vec<T>> {
        self.record_rows("SELECT record FROM harness_runner_send WHERE session_ref=?1 AND json_extract(record,'$.state')='accepted' AND (COALESCE(json_extract(record,'$.delivered.as'),'pending')='pending' OR json_extract(record,'$.reconcile_deadline_ms') IS NOT NULL) ORDER BY seq",Kind::Send)
    }
    /// The ids of the sends [`Self::unsettled_sends`] reads and of the runs that haven't
    /// ended, on every history line that wasn't retired, oldest first.
    pub(in crate::runner) fn unsettled_ids(&self) -> rusqlite::Result<(Vec<String>, Vec<String>)> {
        let ids = |sql: &str| {
            self.tx
                .prepare(sql)?
                .query_map([self.session_ref], |row| row.get(0))?
                .collect::<rusqlite::Result<Vec<String>>>()
        };
        Ok((
            ids("SELECT s.send_id FROM harness_runner_send s INDEXED BY harness_runner_live_send
                 WHERE s.session_ref=?1 AND json_extract(s.record,'$.state')='accepted'
                   AND (COALESCE(json_extract(s.record,'$.delivered.as'),'pending')='pending'
                        OR json_extract(s.record,'$.reconcile_deadline_ms') IS NOT NULL)
                   AND NOT EXISTS(SELECT 1 FROM harness_runner_tombstone t WHERE t.session_ref=?1
                        AND t.lineage=json_extract(s.record,'$.lineage'))
                 ORDER BY s.seq")?,
            ids("SELECT r.run_id FROM harness_runner_run r INDEXED BY harness_runner_live_run
                 WHERE r.session_ref=?1 AND json_extract(r.summary,'$.state') IN ('active','pending')
                   AND NOT EXISTS(SELECT 1 FROM harness_runner_tombstone t WHERE t.session_ref=?1
                        AND t.lineage=json_extract(r.summary,'$.lineage'))
                 ORDER BY r.seq")?,
        ))
    }
    /// Send and delivery IDs in flight across all lineages, oldest send first.
    pub(crate) fn in_flight_sends(&self) -> rusqlite::Result<Vec<(String, String)>> {
        let mut query = self.tx.prepare_cached(IN_FLIGHT_SENDS)?;
        let rows = query.query_map([self.session_ref], |row| Ok((row.get(0)?, row.get(1)?)))?;
        rows.collect()
    }
    /// The oldest live send with an unsettled interrupt target. A held turn can have
    /// any number of queued sends, so use the live-send index and project just one ID,
    /// without decoding the queue's records into Rust.
    pub(crate) fn pending_interrupt_delivery(&self) -> rusqlite::Result<Option<String>> {
        self.tx
            .prepare_cached(
                "SELECT json_extract(record,'$.delivery_id')
                 FROM harness_runner_send INDEXED BY harness_runner_live_send
                 WHERE session_ref=?1
                   AND json_extract(record,'$.lineage')=(
                       SELECT json_extract(record,'$.lineage')
                       FROM harness_runner_session WHERE session_ref=?1)
                   AND json_extract(record,'$.state')='accepted'
                   AND (COALESCE(json_extract(record,'$.delivered.as'),'pending')='pending'
                        OR json_extract(record,'$.reconcile_deadline_ms') IS NOT NULL)
                   AND json_type(record,'$.interrupt_target')='object'
                 ORDER BY seq LIMIT 1",
            )?
            .query_row([self.session_ref], |row| row.get(0))
            .optional()
    }

    /// Whether the run that the session's host runs now was asked to stop: its newest active
    /// run, or, while none is active yet, one that was stopped once the host had its prompt.
    /// It reads only the session's few live runs through their own index, and never the
    /// session's large record, because every new tool call asks it.
    pub(crate) fn current_run_stopping(&self) -> rusqlite::Result<bool> {
        self.tx
            .prepare_cached(
                "SELECT COALESCE(json_extract(summary,'$.cancel_requested'),0)
                 FROM harness_runner_run INDEXED BY harness_runner_live_run
                 WHERE session_ref=?1 AND json_extract(summary,'$.state') IN ('active','pending')
                   AND (json_extract(summary,'$.state')='active'
                        OR json_extract(summary,'$.cancel_requested')=1)
                 ORDER BY json_extract(summary,'$.state')='active' DESC, seq DESC LIMIT 1",
            )?
            .query_row([self.session_ref], |row| row.get(0))
            .optional()
            .map(Option::unwrap_or_default)
    }

    /// [`Self::live_sends`] narrowed to `send_ids`, in the same order: for a caller that
    /// needs only a few sends, which decodes none of the others.
    pub(crate) fn live_sends_among<T: DeserializeOwned>(
        &self,
        send_ids: &[&str],
    ) -> rusqlite::Result<Vec<T>> {
        let mut query = self.tx.prepare_cached("SELECT seq,record FROM harness_runner_send WHERE session_ref=?1 AND send_id=?2 AND json_extract(record,'$.lineage')=(SELECT json_extract(record,'$.lineage') FROM harness_runner_session WHERE session_ref=?1) AND json_extract(record,'$.state')='accepted' AND (COALESCE(json_extract(record,'$.delivered.as'),'pending')='pending' OR json_extract(record,'$.reconcile_deadline_ms') IS NOT NULL)")?;
        let mut found = Vec::new();
        for send_id in send_ids {
            let row = query
                .query_row(params![self.session_ref, send_id], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                })
                .optional()?;
            if let Some(row) = row {
                found.push(row);
            }
        }
        found.sort_by_key(|(seq, _)| *seq);
        found
            .into_iter()
            .map(|(_, raw)| parse(&raw, Kind::Send))
            .collect()
    }
    /// The sweep already read this lineage under the session lock. Reuse it instead
    /// of parsing the large session JSON again just to select outstanding sends.
    pub(crate) fn live_sends_on<T: DeserializeOwned>(
        &self,
        lineage: &str,
    ) -> rusqlite::Result<Vec<T>> {
        self.record_rows_on("SELECT record FROM harness_runner_send WHERE session_ref=?1 AND json_extract(record,'$.lineage')=?2 AND json_extract(record,'$.state')='accepted' AND (COALESCE(json_extract(record,'$.delivered.as'),'pending')='pending' OR json_extract(record,'$.reconcile_deadline_ms') IS NOT NULL) ORDER BY seq", Kind::Send, lineage)
    }

    fn record_rows_on<T: DeserializeOwned>(
        &self,
        sql: &str,
        kind: Kind,
        lineage: &str,
    ) -> rusqlite::Result<Vec<T>> {
        let mut query = self.tx.prepare_cached(sql)?;
        let raw = query.query_map(rusqlite::params![self.session_ref, lineage], |row| {
            row.get::<_, String>(0)
        })?;
        raw.map(|raw| parse(&raw?, kind)).collect()
    }
    /// The deliveries of every session's sends that have no settled outcome, for a start.
    pub(in crate::runner) fn unsettled_deliveries(&self) -> rusqlite::Result<Vec<String>> {
        self.tx
            .prepare(concat!(
                "SELECT json_extract(record,'$.delivery_id')
                 FROM harness_runner_send INDEXED BY harness_runner_unsettled_send
                 WHERE json_extract(record,'$.delivery_id') IS NOT NULL AND ",
                include_str!("idle_send.sql")
            ))?
            .query_map([], |row| row.get(0))?
            .collect()
    }
    /// Parking must not hide unresolved deliveries retained across a lineage move.
    pub fn has_unsettled_sends(&self) -> rusqlite::Result<bool> {
        self.has_unsettled_sends_except(&BTreeSet::new())
    }

    /// The caller can exclude sends it proved were waiting for a delivery boundary
    /// within this same transaction. All other sends still count across lineages.
    pub(crate) fn has_unsettled_sends_except(
        &self,
        boundary_sends: &BTreeSet<&str>,
    ) -> rusqlite::Result<bool> {
        let mut query = self.tx.prepare_cached(concat!(
            "SELECT json_extract(record,'$.state'),json_extract(record,'$.delivered'),
                    json_extract(record,'$.reconcile_deadline_ms'),json_type(record,'$.delivered'),send_id
             FROM harness_runner_send WHERE session_ref=?1 AND ",
            include_str!("idle_send.sql")
        ))?;
        let rows = query.query_map([self.session_ref], |row| {
            Ok((
                row.get::<_, Option<String>>(0)?,
                row.get::<_, Option<String>>(1)?,
                read_optional_u64(row, 2)?,
                row.get::<_, Option<String>>(3)?,
                !boundary_sends.is_empty() && boundary_sends.contains(row.get_ref(4)?.as_str()?),
            ))
        })?;
        for row in rows {
            let (state, delivered, reconciliation, delivered_type, waits_for_boundary) = row?;
            if reconciliation.is_some() {
                return Ok(true);
            }
            if waits_for_boundary {
                continue;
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
        self.change_session_record(self.session_ref, "UPDATE harness_runner_session SET record=json_set(record,'$.parked_recovery',json('false')) WHERE session_ref=?1", &[])?;
        self.session()
    }
    /// The session's host was read again after the repair of a restored store.
    pub(crate) fn clear_restore_recovery(&self) -> rusqlite::Result<()> {
        self.change_session_record(self.session_ref, "UPDATE harness_runner_session SET record=json_remove(record,'$.restore_recovery') WHERE session_ref=?1", &[])
    }
    /// The session's compaction provider must be sent Setup again before anything else
    /// ([`crate::neutral::store::forget_setup`]).
    pub(crate) fn forget_compaction_setup(&self) -> rusqlite::Result<()> {
        crate::neutral::store::forget_setup(self.tx, self.session_ref)
    }
    pub fn set_parking_flags(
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
        self.change_session_record(self.session_ref, "UPDATE harness_runner_session SET record=json_set(record,'$.parked',json(?2),'$.parked_recovery',json(CASE WHEN json_extract(record,'$.parked_recovery')=1 OR ?3 THEN 'true' ELSE 'false' END)) WHERE session_ref=?1", &[&if parked {"true"} else {"false"}, &recovery])?;
        self.session()
    }
    pub(crate) fn send_by_proof<T: DeserializeOwned>(
        &self,
        proof: &str,
    ) -> rusqlite::Result<Option<T>> {
        self.tx.query_row("SELECT record FROM harness_runner_send WHERE session_ref=?1 AND json_extract(record,'$.ordered.proof_id')=?2 AND json_extract(record,'$.ordered.proof_id') IS NOT NULL",params![self.session_ref,proof],|row|row.get::<_,String>(0)).optional()?.map(|raw|parse(&raw,Kind::Send)).transpose()
    }
    /// Whether every run of the session, of any lineage, ended in a state a quiescent
    /// session allows and holds no call. The live-run index alone misses paused
    /// runs and terminal runs with held calls, so use the idle check's predicate.
    pub(crate) fn runs_settled(&self) -> rusqlite::Result<bool> {
        self.tx
            .prepare_cached(concat!(
                "SELECT NOT EXISTS(SELECT 1 FROM harness_runner_run WHERE session_ref=?1 AND ",
                include_str!("idle_run.sql"),
                ")"
            ))?
            .query_row([self.session_ref], |row| row.get(0))
    }

    /// What a recovered session's `resume` event lists: the ids of the sends still holding
    /// their prompt, oldest first, and of the calls left `indeterminate`, in run and call
    /// order. Every session is asked at a start, so both come from the indexes of what isn't
    /// settled: reading a long session's sends and calls from the disk took ten seconds. Each
    /// query repeats the condition its index was made with, or SQLite can't use the index.
    pub(crate) fn resume_lists(&self) -> rusqlite::Result<(Vec<String>, Vec<String>)> {
        let ids = |sql: &str| -> rusqlite::Result<Vec<String>> {
            self.tx
                .prepare(sql)?
                .query_map([self.session_ref], |row| row.get(0))?
                .collect()
        };
        let unhanded = ids("SELECT json_extract(record,'$.send_id')
             FROM harness_runner_send INDEXED BY harness_runner_live_send
             WHERE session_ref=?1 AND json_extract(record,'$.state')='accepted'
               AND (COALESCE(json_extract(record,'$.delivered.as'),'pending')='pending'
                    OR json_extract(record,'$.reconcile_deadline_ms') IS NOT NULL)
               AND json_type(record,'$.prompt')='text' ORDER BY seq")?;
        let indeterminate = ids("SELECT json_extract(c.record,'$.tool_call_id')
             FROM harness_runner_call c INDEXED BY harness_runner_call_live
             JOIN harness_runner_run r ON r.session_ref=c.session_ref AND r.run_id=c.run_id
             WHERE c.session_ref=?1 AND c.outcome IN ('pending','indeterminate')
               AND c.outcome='indeterminate' ORDER BY r.seq, c.slot")?;
        Ok((unhanded, indeterminate))
    }

    pub fn live_runs<T: DeserializeOwned>(&self) -> rusqlite::Result<Vec<T>> {
        self.record_rows("SELECT summary FROM harness_runner_run WHERE session_ref=?1 AND json_extract(summary,'$.lineage')=(SELECT json_extract(record,'$.lineage') FROM harness_runner_session WHERE session_ref=?1) AND json_extract(summary,'$.state') IN ('active','pending') ORDER BY seq",Kind::Run)
    }
    pub fn live_runs_on<T: DeserializeOwned>(&self, lineage: &str) -> rusqlite::Result<Vec<T>> {
        #[cfg(any(test, feature = "test-seams"))]
        crate::runner::tests_sweep_cost::count("live run summary queries", 1);
        self.record_rows_on("SELECT summary FROM harness_runner_run WHERE session_ref=?1 AND json_extract(summary,'$.lineage')=?2 AND json_extract(summary,'$.state') IN ('active','pending') ORDER BY seq", Kind::Run, lineage)
    }

    /// The model of the newest run on `lineage` whose start message the host stored: the
    /// model the host was last asked to run a turn under. `None` when no such run records
    /// a model.
    pub(crate) fn newest_started_run_model(
        &self,
        lineage: &str,
    ) -> rusqlite::Result<Option<thalamus_harness::ledger::RunModel>> {
        let model: Option<String> = self
            .tx
            .query_row(
                "SELECT json_extract(summary,'$.model') FROM harness_runner_run \
                 WHERE session_ref=?1 AND json_extract(summary,'$.lineage')=?2 \
                   AND json_extract(summary,'$.start_message') IS NOT NULL \
                 ORDER BY seq DESC LIMIT 1",
                params![self.session_ref, lineage],
                |row| row.get(0),
            )
            .optional()?
            .flatten();
        Ok(model.and_then(|text| serde_json::from_str(&text).ok()))
    }

    /// Host-wait timing depends on the newest end by timestamp, not by run order:
    /// two runs can finish out of order. Read those scalar facts without hydrating
    /// any historical calls or steer members.
    pub(crate) fn host_wait_boundary(&self, lineage: &str) -> rusqlite::Result<(u64, bool, bool)> {
        self.tx.query_row(
            "SELECT MAX(ended), MAX(started), MAX(CASE WHEN ceiling THEN ended END), MAX(paused)
             FROM (SELECT json_extract(summary,'$.ended_at') AS ended,
                          json_extract(summary,'$.started_at') AS started,
                          (json_extract(summary,'$.state')='context_ceiling' OR
                           json_extract(summary,'$.context_ceiling') IS NOT NULL) AS ceiling,
                          json_extract(summary,'$.state')='paused' AS paused
                   FROM harness_runner_run WHERE session_ref=?1
                     AND json_extract(summary,'$.lineage')=?2)",
            params![self.session_ref, lineage],
            |row| {
                let ended = read_optional_u64(row, 0)?.unwrap_or(0);
                let started = read_optional_u64(row, 1)?;
                let ceiling = read_optional_u64(row, 2)?;
                let paused = row.get::<_, Option<bool>>(3)?.unwrap_or(false);
                Ok((
                    ended,
                    ceiling == Some(ended) && started.is_none_or(|at| at <= ended),
                    paused,
                ))
            },
        )
    }
    /// The runs [`Self::live_runs`] reads, in the same order, each as its id and its
    /// stored text, unparsed. Two reads that answer the same list mean no run of the
    /// session started or ended between them, and none that is going was written.
    pub(crate) fn live_run_rows(&self) -> rusqlite::Result<Vec<(String, String)>> {
        let mut query = self.tx.prepare_cached("SELECT run_id,summary FROM harness_runner_run WHERE session_ref=?1 AND json_extract(summary,'$.lineage')=(SELECT json_extract(record,'$.lineage') FROM harness_runner_session WHERE session_ref=?1) AND json_extract(summary,'$.state') IN ('active','pending') ORDER BY seq")?;
        let rows = query.query_map([self.session_ref], |row| Ok((row.get(0)?, row.get(1)?)))?;
        rows.collect()
    }
    /// Decode the same summaries the observer retains for its write check. One query
    /// supplies both, so there is no second index walk or copy from SQLite.
    pub(crate) fn live_runs_with_rows_on<T: DeserializeOwned>(
        &self,
        lineage: &str,
    ) -> rusqlite::Result<(Vec<T>, LiveRunRows)> {
        #[cfg(any(test, feature = "test-seams"))]
        crate::runner::tests_sweep_cost::count("live run summary queries", 1);
        let mut query = self.tx.prepare_cached("SELECT run_id,summary FROM harness_runner_run WHERE session_ref=?1 AND json_extract(summary,'$.lineage')=?2 AND json_extract(summary,'$.state') IN ('active','pending') ORDER BY seq")?;
        let rows = query.query_map(params![self.session_ref, lineage], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
        let rows: LiveRunRows = rows.collect::<rusqlite::Result<_>>()?;
        let runs = rows
            .iter()
            .map(|(_, summary)| parse(summary, Kind::Run))
            .collect::<rusqlite::Result<_>>()?;
        Ok((runs, rows))
    }
    pub fn run_state<T: DeserializeOwned>(&self, id: &str) -> rusqlite::Result<Option<T>> {
        self.tx
            .prepare_cached(
                "SELECT summary FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2",
            )?
            .query_row(params![self.session_ref, id], |row| row.get::<_, String>(0))
            .optional()?
            .map(|raw| parse(&raw, Kind::Run))
            .transpose()
    }
    pub fn mid_owner(&self, mid: &str) -> rusqlite::Result<Option<(String, Option<String>)>> {
        self.tx.prepare_cached("SELECT run_id,delivered_as FROM harness_runner_mid_owner WHERE session_ref=?1 AND mid=?2")?.query_row(params![self.session_ref,mid],|row| Ok((row.get(0)?,row.get(1)?))).optional()
    }

    /// Whether this session has a record of run `run`. A chat that came from another harness or
    /// another computer has messages of runs without one: all of those runs are over.
    pub(crate) fn has_run_record(&self, run: &str) -> rusqlite::Result<bool> {
        self.tx
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2)",
            )?
            .query_row(params![self.session_ref, run], |row| row.get(0))
    }

    /// The run of message `mid` when a change of harness brought the message here. That run ended
    /// on the other harness, and only its id came along. Every other owner is bound while its
    /// run has a record: the store refuses the row otherwise.
    pub(crate) fn brought_run(&self, mid: &str) -> rusqlite::Result<Option<String>> {
        self.tx
            .prepare_cached(
                "SELECT o.run_id FROM harness_runner_mid_owner o
                 WHERE o.session_ref=?1 AND o.mid=?2 AND NOT EXISTS(
                   SELECT 1 FROM harness_runner_run r
                   WHERE r.session_ref=o.session_ref AND r.run_id=o.run_id)",
            )?
            .query_row(params![self.session_ref, mid], |row| row.get(0))
            .optional()
    }

    /// The promotion marker belonging to this run's own send, if still retained.
    pub(in crate::runner) fn pi_resume_of(
        &self,
        run: &crate::runner::RunRecord,
    ) -> rusqlite::Result<Option<crate::runner::promote::PiResume>> {
        if run.send_id.is_empty() {
            return Ok(None);
        }
        self.tx
            .query_row(
                "SELECT record -> '$.ordered.pi_resume' FROM harness_runner_send
             WHERE session_ref=?1 AND send_id=?2 AND json_extract(record,'$.run_id')=?3
               AND json_type(record,'$.ordered.pi_resume')='object'",
                params![self.session_ref, run.send_id, run.run_id],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .map(|raw| parse(&raw, Kind::Send))
            .transpose()
    }
    pub(crate) fn needs_mid_owner(
        &self,
        mid: &str,
        run: &str,
        delivered: Option<&str>,
    ) -> rusqlite::Result<bool> {
        Ok(self.mid_owner(mid)?.is_none_or(|(owner, mode)| {
            owner != run || delivered.is_some_and(|delivery| mode.as_deref() != Some(delivery))
        }))
    }
    /// The facts kept beside user message `mid` from the send that wrote it: its sender,
    /// the sender's key for that send, its `client_message_id` and its display marks.
    pub fn message_send_facts(&self, mid: &str) -> rusqlite::Result<SendFacts> {
        // A steer may join another principal's run. Read the send from its delivery
        // receipt, not from the run owner, and keep the facts outside the message.
        let own = self.recorded_deliveries(mid)?;
        if let Some(found) = SendFacts::of_message(own) {
            return Ok(found);
        }
        let imported = self.imported_deliveries(mid)?;
        let imported = imported.into_iter().map(SendFacts::from_import).collect();
        Ok(SendFacts::of_message(imported).unwrap_or_default())
    }

    fn recorded_deliveries(&self, mid: &str) -> rusqlite::Result<Vec<SendFacts>> {
        let mut statement = self.tx.prepare_cached(MESSAGE_SEND_FACTS)?;
        let rows = statement.query_map(params![self.session_ref, mid], |row| {
            let mut facts = SendFacts::from_delivery(row)?;
            facts.reminder = row.get::<_, Option<bool>>(8)?.unwrap_or(false);
            Ok(facts)
        })?;
        rows.collect()
    }

    /// The message that send `send_id` wrote, once the host has taken it, and what the send says
    /// of it.
    pub(crate) fn landed_send(
        &self,
        send_id: &str,
    ) -> rusqlite::Result<Option<(String, SendFacts)>> {
        let found = self
            .tx
            .prepare_cached(LANDED_SEND)?
            .query_row(params![self.session_ref, send_id], |row| {
                Ok((
                    row.get::<_, Option<String>>(8)?,
                    SendFacts::from_delivery(row)?,
                ))
            })
            .optional()?;
        Ok(found.and_then(|(mid, facts)| Some((mid?, facts))))
    }

    pub(crate) fn imported_display<T: serde::de::DeserializeOwned>(
        &self,
        kind: &str,
        id: &str,
    ) -> rusqlite::Result<Option<T>> {
        let raw: Option<String> = self.tx.prepare_cached(
            "SELECT facts FROM harness_runner_imported_display WHERE session_ref=?1 AND kind=?2 AND id=?3",
        )?.query_row(params![self.session_ref, kind, id], |row| row.get(0)).optional()?;
        raw.as_deref().map(decode).transpose()
    }

    fn imported_deliveries(
        &self,
        mid: &str,
    ) -> rusqlite::Result<Vec<crate::runner_snapshot::display::Delivery>> {
        let deliveries: Option<Vec<crate::runner_snapshot::display::Delivery>> =
            self.imported_display("message", mid)?;
        let Some(mut deliveries) = deliveries else {
            return Ok(Vec::new());
        };
        // Kept as a fact of its own, which a build from before it doesn't look for. The message
        // may have had several sends, and it isn't known which of them was changed.
        if let Some(first) = deliveries.first_mut() {
            let changed: Option<Vec<String>> = self.imported_display(CHANGED_BY, mid)?;
            first.changed_by = changed.unwrap_or_default();
        }
        Ok(deliveries)
    }

    /// More than one send can land in the same host message. Read every receipt
    /// naming that message so each framed text must match a different delivery.
    pub(crate) fn message_send_deliveries(&self, mid: &str) -> rusqlite::Result<Vec<SendFacts>> {
        let mut facts = self.recorded_deliveries(mid)?;
        facts.extend(
            self.imported_deliveries(mid)?
                .into_iter()
                .map(SendFacts::from_import),
        );
        Ok(facts)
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
                    super::DeliveredMessage {
                        mid: row.get(0)?,
                        sender: row.get(1)?,
                        template: row.get(2)?,
                        keep: row.get(3)?,
                        notice: row.get(4)?,
                        from_app: row.get(6)?,
                    },
                    row.get::<_, Option<String>>(5)?,
                ))
            })?;
            for row in rows {
                let (delivered, speaks_for) = row?;
                let speaks_for = speaks_for.map(|mark| decode(&mark)).transpose()?;
                out.push((delivered, speaks_for));
            }
            for delivery in self.imported_deliveries(mid)? {
                out.push((
                    super::DeliveredMessage {
                        mid: (*mid).to_owned(),
                        sender: delivery.sender,
                        template: delivery.template,
                        keep: delivery.marks.keep,
                        notice: delivery.marks.notice && delivery.notice_maps,
                        from_app: delivery.client_message_id.is_some(),
                    },
                    delivery.marks.speaks_for,
                ));
            }
        }
        Ok(out)
    }
    /// Whether a send's delivery was handed to the host and isn't yet bound to the
    /// message it wrote. Until it is, a user message the host just stored may be that
    /// delivery's, so its sender isn't known yet (runner contract `message_senders`).
    pub(crate) fn delivery_awaiting_binding(&self) -> rusqlite::Result<bool> {
        self.tx
            .prepare_cached(DELIVERY_AWAITING_BINDING)?
            .query_row(params![self.session_ref], |row| row.get(0))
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
                        ordinal: read_u64(row, 1)?,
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
        for ordinal in
            query.query_map(params![self.session_ref, lineage], |row| read_u64(row, 0))?
        {
            let ordinal = ordinal?;
            if let Some(last) = ranges.last_mut().filter(|last| last.1 == ordinal) {
                last.1 += 1;
            } else {
                ranges.push((ordinal, ordinal + 1));
            }
        }
        Ok(ranges)
    }
    pub fn bind_mid_owner(
        &self,
        mid: &str,
        run: &str,
        delivered: Option<&str>,
    ) -> rusqlite::Result<()> {
        if self.keeps_pi_promotion_binding(mid, run)? {
            return Ok(());
        }
        self.tx.execute("INSERT INTO harness_runner_mid_owner(session_ref,mid,run_id,delivered_as) VALUES (?1,?2,?3,?4) ON CONFLICT(session_ref,mid) DO UPDATE SET run_id=excluded.run_id,delivered_as=COALESCE(excluded.delivered_as,delivered_as) WHERE run_id IS NOT excluded.run_id OR (?4 IS NOT NULL AND delivered_as IS NOT ?4)",params![self.session_ref,mid,run,delivered])?;
        Ok(())
    }

    /// A terminal run cannot take back the prompt of a live Pi promotion successor.
    pub(in crate::runner) fn keeps_pi_promotion_binding(
        &self,
        mid: &str,
        run: &str,
    ) -> rusqlite::Result<bool> {
        let Some((owner, _)) = self.mid_owner(mid)?.filter(|(owner, _)| owner != run) else {
            return Ok(false);
        };
        let Some(successor) = self
            .run_state::<crate::runner::RunRecord>(&owner)?
            .filter(|run| !run.terminal())
        else {
            return Ok(false);
        };
        Ok(self
            .pi_resume_of(&successor)?
            .is_some_and(|resume| resume.mid == mid)
            && self
                .run_state::<crate::runner::RunRecord>(run)?
                .is_some_and(|old| old.terminal()))
    }
    pub(crate) fn window_landings(
        &self,
        lineage: &str,
    ) -> rusqlite::Result<Vec<crate::runner::SendRecord>> {
        let mut query = self.tx.prepare(WINDOW_LANDINGS)?;
        let records = query
            .query_map(params![self.session_ref, lineage], |row| {
                row.get::<_, String>(0)
            })?
            .map(|raw| parse(&raw?, Kind::Send))
            .collect();
        records
    }
    pub(crate) fn run_steers(&self, id: &str) -> rusqlite::Result<Vec<String>> {
        self.tx.prepare("SELECT send_id FROM harness_runner_run_steer WHERE session_ref=?1 AND run_id=?2 ORDER BY seq")?.query_map(params![self.session_ref,id],|row| { decoded(Kind::Run); row.get(0) })?.collect()
    }
    pub fn join_run(&self, id: &str, send: &str) -> rusqlite::Result<()> {
        if self.tx.execute("INSERT OR IGNORE INTO harness_runner_run_steer(session_ref,run_id,seq,send_id) SELECT ?1,?2,COALESCE(MAX(seq)+1,0),?3 FROM harness_runner_run_steer WHERE session_ref=?1 AND run_id=?2",params![self.session_ref,id,send])? > 0 { written(Kind::Run); }
        Ok(())
    }

    /// Attribute newly landed rides in delivery order without rewriting an active run.
    pub fn put_ride_sends(
        &self,
        carrying: Option<&str>,
        sends: &mut [crate::runner::SendRecord],
    ) -> rusqlite::Result<()> {
        // Routing tracks unanswered questions only in the summary. They do not
        // affect delivery notices. Any other difference still requires a full
        // run write to repair the summary and update earlier notices.
        let append_only = match carrying {
            Some(id) => {
                self.tx
                    .prepare_cached(
                        "SELECT (record IS summary OR
                           (json_type(summary,'$.open_account_questions') IS 'object'
                            AND record IS json_remove(summary,'$.open_account_questions')))
                     AND json_extract(record,'$.calls_external') IS 1
                     AND json_extract(record,'$.state') IS 'active'
                     AND json_extract(record,'$.run_id') IS run_id
                 FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2",
                    )?
                    .query_row(params![self.session_ref, id], |r| r.get::<_, bool>(0))
                    .optional()?
                    == Some(true)
            }
            None => false,
        };
        let mut rewrite = if append_only {
            None
        } else if let Some(id) = carrying {
            self.run::<crate::runner::RunRecord>(id)?
        } else {
            None
        };
        let run_id = rewrite
            .as_ref()
            .map(|run| run.run_id.as_str())
            .or(carrying.filter(|_| append_only));
        for send in sends.iter_mut() {
            if let Some(id) = run_id {
                send.run_id = id.to_owned();
            }
            self.put_send(&send.send_id, send)?;
        }

        if let Some(id) = carrying.filter(|_| append_only) {
            for send in sends {
                self.join_run(id, &send.send_id)?;
            }
            let repairs = super::super::send_events::ride_notice_repairs(self, id)?;
            self.notice_sends.borrow_mut().extend(repairs);
        } else if let Some(run) = &mut rewrite {
            run.steers
                .extend(sends.iter().map(|send| send.send_id.clone()));
            self.put_run(&run.run_id, run)?;
        }
        Ok(())
    }

    /// Take `send` off run `id`'s steers: a steer that became a run of its own no longer
    /// joins the run it was handed into. Writing a run's state only adds steers
    /// ([`Self::put_run_state`]), so leaving one takes this.
    pub(crate) fn leave_run(&self, id: &str, send: &str) -> rusqlite::Result<()> {
        if self.tx.execute(
            "DELETE FROM harness_runner_run_steer WHERE session_ref=?1 AND run_id=?2 AND send_id=?3",
            params![self.session_ref, id, send],
        )? > 0
        {
            written(Kind::Run);
        }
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
        value["steers"] = json!(self.run_steers(id)?);
        if calls && value["calls_external"] == true {
            let mut query=self.tx.prepare("SELECT record FROM harness_runner_call WHERE session_ref=?1 AND run_id=?2 ORDER BY slot")?;
            let records = query
                .query_map(params![self.session_ref, id], |row| row.get::<_, String>(0))?
                .map(|raw| parse::<Value>(&raw?, Kind::Call))
                .collect::<rusqlite::Result<Vec<_>>>()?;
            value["calls"] = json!(records);
            let cursors=self.tx.prepare("SELECT cursor,offset FROM harness_runner_call_cursor WHERE session_ref=?1 AND run_id=?2")?.query_map(params![self.session_ref,id],|row| { decoded(Kind::Call); Ok((row.get::<_,String>(0)?,read_usize(row, 1)?)) })?.collect::<rusqlite::Result<std::collections::BTreeMap<_,_>>>()?;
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

#[cfg(test)]
mod submit_call_index_tests {
    use super::*;

    #[test]
    fn query_plans_seek_the_submit_run_and_call_message_indexes() {
        let fixture = crate::runner::stand_in::fixture();
        fixture
            .store
            .with_read(|conn| {
                let plan = |sql, args: &[&dyn rusqlite::ToSql]| {
                    conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                        .query_map(args, |row| row.get::<_, String>(3))?
                        .collect::<rusqlite::Result<Vec<_>>>()
                };
                let guard = plan(SESSION_HAS_SUBMIT_RUN, &[&"session"])?;
                assert!(
                    guard
                        .iter()
                        .any(|step| step.starts_with("SEARCH harness_runner_run")
                            && step.contains("harness_runner_submit_run (session_ref=?)")),
                    "{guard:?}"
                );
                let owner = plan(RUN_OF_CALL_MESSAGE, &[&"session", &"message"])?;
                assert!(
                    owner
                        .iter()
                        .any(|step| step.starts_with("SEARCH harness_runner_call")
                            && step.contains(
                                "harness_runner_call_message (session_ref=? AND native_mid=?)"
                            )),
                    "{owner:?}"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[ignore = "manual warm-cache benchmark, with --nocapture"]
    fn submit_call_lookup_cost_at_170000_calls() {
        use std::{hint::black_box, time::Instant};

        let fixture = crate::runner::stand_in::fixture();
        fixture
            .store
            .with_conn_fenced(|tx| {
                tx.execute_batch(
                    "DROP INDEX harness_runner_call_message;
                 DROP INDEX harness_runner_submit_run;
                 WITH RECURSIVE seq(n) AS (VALUES(0) UNION ALL SELECT n+1 FROM seq WHERE n<169999)
                 INSERT INTO harness_runner_call
                 SELECT 'session','run',n,printf('message-%06d',min(n,169993)),n,
                        printf('call-%06d',n),'succeeded','{}' FROM seq;",
                )
            })
            .unwrap();

        let measure = |label: &str, check_guard: bool, expected_owner: Option<&str>| {
            for calls in [1, 7] {
                let step = || {
                    for _ in 0..calls {
                        let owner = fixture
                            .runner
                            .store
                            .snapshot("session", |tx| {
                                if check_guard && !tx.session_has_submit_run()? {
                                    return Ok(None);
                                }
                                tx.run_of_call_message("message-169993")
                            })
                            .unwrap();
                        assert_eq!(black_box(owner).as_deref(), expected_owner);
                    }
                };
                step(); // Warm the SQLite page and statement caches before measuring.
                let mut samples = (0..21)
                    .map(|_| {
                        let start = Instant::now();
                        step();
                        start.elapsed()
                    })
                    .collect::<Vec<_>>();
                samples.sort_unstable();
                println!(
                    "{label}, {calls} call(s): median {:?}",
                    samples[samples.len() / 2]
                );
            }
        };
        // All seven calls in a reply share its message key. Use an end-of-table hit
        // for the scan; a new reply whose calls aren't stored yet scans the same rows.
        measure("before: scan", false, Some("run"));
        fixture
            .store
            .with_conn_fenced(|tx| tx.execute_batch(include_str!("submit_call_index.sql")))
            .unwrap();
        measure("after: ordinary guard", true, None);
        fixture
            .store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary)
                 VALUES ('session','run',1,'{}',?1)",
                    [r#"{"structured_request":{"mode":"submit_tool"}}"#],
                )
            })
            .unwrap();
        measure("after: submit guard + indexed lookup", true, Some("run"));
    }
}

#[cfg(test)]
mod interrupt_delivery_tests {
    use super::*;

    #[tokio::test]
    async fn pending_interrupt_projects_one_id_past_unrelated_queued_sends() {
        let fixture = crate::runner::stand_in::fixture();
        let store = &fixture.runner.store;
        store.write("waiting-turn", |tx| {
            tx.put_session(&json!({"lineage": "current"}), 1)?;
            // These rows carry only the projection's fields. Hydrating every queued
            // send as a full send record would fail even though the ID is readable.
            let insert = |id: &str, seq: u32, record: Value| {
                tx.tx.execute(
                    "INSERT INTO harness_runner_send(session_ref,send_id,seq,record) VALUES (?1,?2,?3,?4)",
                    params![tx.session_ref, id, seq, record.to_string()],
                )?;
                Ok::<_, rusqlite::Error>(())
            };
            insert("old-line", 0, json!({"lineage":"old", "state":"accepted",
                "interrupt_target":{}, "delivery_id":"old-stop"}))?;
            for seq in 1..=256 {
                insert(&format!("queued-{seq}"), seq, json!({
                    "lineage":"current", "state":"accepted", "delivery":"queue"
                }))?;
            }
            assert_eq!(tx.pending_interrupt_delivery()?, None);
            insert("interrupt", 257, json!({"lineage":"current", "state":"accepted",
                "interrupt_target":{}, "delivery_id":"the-stop"}))?;
            Ok(())
        }).unwrap();
        assert_eq!(
            store
                .snapshot("waiting-turn", |tx| tx.pending_interrupt_delivery())
                .unwrap(),
            Some("the-stop".to_owned())
        );
    }
}

/// The run states in which no call of the run can still be running, as an SQL list.
pub(crate) const ENDED_RUN_STATES: &str =
    "'completed','interrupted','cancelled','error','max_steps','context_ceiling','retracted'";

/// An SQL condition, on a `harness_runner_live_call` row aliased `l`, that holds unless
/// the row's run has ended ([`ENDED_RUN_STATES`]).
pub(crate) fn live_call_run_open() -> String {
    format!(
        "NOT EXISTS(SELECT 1 FROM harness_runner_run r WHERE r.session_ref=l.session_ref
         AND r.run_id=l.run_id AND json_extract(r.summary,'$.state') IN ({ENDED_RUN_STATES}))"
    )
}

#[cfg(test)]
mod sent_text_tests {
    use super::*;
    use crate::runner::stand_in::{fixture, owner};

    /// What tells Pi's image notes from the sender's words in a read has to work for good, and
    /// a landed text is erased within seconds.
    #[tokio::test]
    async fn the_digest_of_a_sent_text_is_known_after_the_text_is_erased() {
        let f = fixture();
        let send = crate::runner::tests::send("Look at this.", "first");
        f.call(&owner(), "session.send", send).await.unwrap();
        let reference = owner().session_ref().unwrap();
        f.handover_finished(&reference).await;
        f.host.answer(&f.host.only(), "done");
        f.observe(&reference).await;
        let facts = || {
            let mids: Vec<String> = f
                .store
                .with_read(|conn| {
                    conn.prepare(
                        "SELECT json_extract(receipt,'$.host_metadata.message_id') FROM harness_delivery",
                    )?
                    .query_map([], |row| row.get(0))?
                    .collect()
                })
                .unwrap();
            let [mid] = mids.as_slice() else {
                panic!("{mids:?}");
            };
            let store = &f.runner.store;
            store
                .snapshot(&reference, |tx| tx.message_send_facts(mid))
                .unwrap()
        };
        let sent = Some(delivery_text_sha256("Look at this."));
        assert_eq!(facts().sent_text_sha256(), sent);
        assert_eq!(f.runner.store.scrub_landed_receipt_text().unwrap(), 1);
        assert_eq!(facts().text.as_deref(), Some(""), "the text is erased");
        assert_eq!(facts().sent_text_sha256(), sent);
    }
}
