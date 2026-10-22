//! The runner's durable records, in the `harness_runner` namespace of the module store.
//!
//! Every record is a JSON document validated by its Rust type before it is written. A
//! write that also appends stream events does both in one transaction, so a subscriber
//! never sees an event whose state change was lost, or a state change without its event.
//!
//! Each session's event log also has a change signal: a `watch` channel the writer bumps
//! after a transaction that appended events has committed. A subscription waits on it
//! instead of polling the store, so an idle session costs no reads at all.
use super::{Cursor, Error};
use cortexkit_store::SqliteStore;
use rusqlite::{params, OptionalExtension, Transaction};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::watch;

mod retention;
// Entry storage is installed but does not replace the legacy session record yet.
pub(crate) mod compaction_facts;
#[allow(dead_code)]
pub(crate) mod entries;
pub(crate) mod media;
pub(crate) mod projections;
pub(crate) mod transcript;
pub(crate) mod window;

#[derive(Clone)]
pub(crate) struct Store {
    db: Arc<SqliteStore>,
    high_water: Option<Arc<thalamus_high_water::HighWater>>,
    /// Per session: a counter bumped after each committed write that appended events.
    signals: Arc<Mutex<HashMap<String, watch::Sender<u64>>>>,
    /// How many times the event log was read, so tests can prove an idle subscription
    /// costs nothing.
    event_reads: Arc<AtomicU64>,
    #[cfg(test)]
    write_transactions: Arc<AtomicU64>,
}

pub(crate) struct Tx<'a> {
    tx: &'a Transaction<'a>,
    session_ref: &'a str,
    events: Vec<Value>,
    high_water: Option<&'a thalamus_high_water::HighWater>,
}

pub(crate) struct Admission {
    pub owner: super::Owner,
    pub senders: Vec<cortexkit_role_llm_runner::delivery_order::PlanSender>,
    pub provider: Option<String>,
}

fn encode<T: Serialize>(value: &T) -> rusqlite::Result<String> {
    serde_json::to_string(value).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
}
fn decode<T: DeserializeOwned>(text: &str) -> rusqlite::Result<T> {
    // A record this build cannot read came from a newer writer; it is refused by name
    // rather than skipped or treated as corruption.
    serde_json::from_str(text).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(
            0,
            rusqlite::types::Type::Text,
            format!("runner record from a newer writer: {e}").into(),
        )
    })
}

pub(crate) mod user_commands;

impl<'a> Tx<'a> {
    /// A handle on a transaction the store did not open: the removals journal's replay,
    /// which runs while the store is being opened. It queues no events and admits
    /// nothing to the high-water clocks, which are not open yet.
    pub(crate) fn detached(tx: &'a Transaction<'a>, session_ref: &'a str) -> Self {
        Tx {
            tx,
            session_ref,
            events: Vec::new(),
            high_water: None,
        }
    }
}

impl Tx<'_> {
    /// Read only the stored owner, senders, and provider for admission, without
    /// deserializing transcript history.
    pub fn admission(&self) -> rusqlite::Result<Option<Admission>> {
        self.tx
            .query_row(
                "SELECT json_extract(record, '$.owner'),
                        json_extract(record, '$.senders'),
                        json_extract(record, '$.compaction.item.provider')
                 FROM harness_runner_session WHERE session_ref=?1",
                [self.session_ref],
                |row| {
                    let owner: String = row.get(0)?;
                    let senders: Option<String> = row.get(1)?;
                    Ok(Admission {
                        owner: decode(&owner)?,
                        senders: senders
                            .as_deref()
                            .map(decode)
                            .transpose()?
                            .unwrap_or_default(),
                        provider: row.get(2)?,
                    })
                },
            )
            .optional()
    }

    pub(crate) fn refreeze_system(
        &self,
        lineage: &str,
        model: &str,
        host: &str,
    ) -> rusqlite::Result<String> {
        self.tx.execute(
            "INSERT INTO harness_runner_system(session_ref,lineage,model,host) VALUES (?1,?2,?3,?4)
             ON CONFLICT(session_ref) DO UPDATE SET lineage=excluded.lineage, model=excluded.model, host=excluded.host",
            params![self.session_ref, lineage, model, host],
        )?;
        Ok(host.to_owned())
    }
    pub fn session<T: DeserializeOwned>(&self) -> rusqlite::Result<Option<T>> {
        self.tx
            .query_row(
                "SELECT record FROM harness_runner_session WHERE session_ref=?1",
                [self.session_ref],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .map(|t| decode(&t))
            .transpose()
    }
    pub fn put_session<T: Serialize>(&self, record: &T, now: u64) -> rusqlite::Result<()> {
        let mut next = serde_json::to_value(record)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        if next["expired_at"].is_null() {
            thalamus_runner_core::retention::activate(self.tx, self.session_ref)?;
        }
        let old = self.session::<Value>()?.unwrap_or(Value::Null);
        if next["lineage"].is_string() {
            let previous = old["history_version"].as_u64().unwrap_or(0);
            let rewritten = old["lineage"].is_string() && old["lineage"] != next["lineage"];
            // Today lineage changes mean a visible-history rewrite. When cuts
            // begin lineages, they must preserve this version instead. Derive it
            // from the stored record so a stale caller cannot rewind the counter.
            let version = previous
                .checked_add(u64::from(rewritten))
                .ok_or(rusqlite::Error::InvalidQuery)?;
            next["history_version"] = version.into();
        }
        if let Some(lineage) = next["lineage"]
            .as_str()
            .filter(|_| next["expired_at"].is_null())
        {
            let created = self.tx.execute(
                "INSERT OR IGNORE INTO harness_runner_lineage(session_ref,lineage) VALUES (?1,?2)",
                params![self.session_ref, lineage],
            )?;
            if created > 0 {
                self.tx.execute(
                    "INSERT INTO harness_runner_window(session_ref,lineage) VALUES (?1,?2)",
                    params![self.session_ref, lineage],
                )?;
            }
        }
        if let Some(handle) = self.high_water {
            let count = ["lineage_no", "lineage_generation", "history_version"]
                .into_iter()
                .map(|field| {
                    next[field]
                        .as_u64()
                        .unwrap_or(0)
                        .saturating_sub(old[field].as_u64().unwrap_or(0))
                })
                .sum();
            handle
                .admit(self.tx, thalamus_high_water::LINEAGES.name, count)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        }
        self.tx.execute(
            "INSERT INTO harness_runner_session(session_ref,record,updated_at) VALUES (?1,?2,?3)
             ON CONFLICT(session_ref) DO UPDATE SET record=excluded.record, updated_at=excluded.updated_at",
            params![self.session_ref, encode(&next)?, now as i64],
        )?;
        Ok(())
    }
    pub fn send<T: DeserializeOwned>(&self, send_id: &str) -> rusqlite::Result<Option<T>> {
        self.tx
            .query_row(
                "SELECT record FROM harness_runner_send WHERE session_ref=?1 AND send_id=?2",
                [self.session_ref, send_id],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .map(|t| decode(&t))
            .transpose()
    }
    pub fn put_send<T: Serialize>(&self, send_id: &str, record: &T) -> rusqlite::Result<()> {
        let seq: i64 = self.tx.query_row(
            "SELECT COALESCE((SELECT seq FROM harness_runner_send WHERE session_ref=?1 AND send_id=?2),
                    (SELECT COALESCE(MAX(seq),0)+1 FROM harness_runner_send WHERE session_ref=?1))",
            [self.session_ref, send_id],
            |r| r.get(0),
        )?;
        self.tx.execute(
            "INSERT INTO harness_runner_send(session_ref,send_id,seq,record) VALUES (?1,?2,?3,?4)
             ON CONFLICT(session_ref,send_id) DO UPDATE SET record=excluded.record",
            params![self.session_ref, send_id, seq, encode(record)?],
        )?;
        Ok(())
    }
    /// Only the `delivered` member of one send record, without decoding the rest of it
    /// (a send delivered with a tool result also carries its own entry's bytes).
    pub fn send_delivered<T: DeserializeOwned>(
        &self,
        send_id: &str,
    ) -> rusqlite::Result<Option<T>> {
        self.tx
            .query_row(
                "SELECT json_extract(record, '$.delivered') FROM harness_runner_send WHERE session_ref=?1 AND send_id=?2",
                [self.session_ref, send_id],
                |r| r.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten()
            .map(|t| decode(&t))
            .transpose()
    }
    pub fn sends<T: DeserializeOwned>(&self) -> rusqlite::Result<Vec<T>> {
        rows(
            self.tx,
            "SELECT record FROM harness_runner_send WHERE session_ref=?1 ORDER BY seq",
            self.session_ref,
        )
    }
    pub fn run<T: DeserializeOwned>(&self, run_id: &str) -> rusqlite::Result<Option<T>> {
        self.tx
            .query_row(
                "SELECT record FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2",
                [self.session_ref, run_id],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .map(|t| decode(&t))
            .transpose()
    }
    pub fn put_run<T: Serialize>(&self, run_id: &str, record: &T) -> rusqlite::Result<()> {
        let seq: i64 = self.tx.query_row(
            "SELECT COALESCE((SELECT seq FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2),
                    (SELECT COALESCE(MAX(seq),0)+1 FROM harness_runner_run WHERE session_ref=?1))",
            [self.session_ref, run_id],
            |r| r.get(0),
        )?;
        // The summary is the record without its tool calls: status, result and page
        // readers need the run's state, never every call it made.
        let mut summary = serde_json::to_value(record)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        if let Some(fields) = summary.as_object_mut() {
            fields.remove("calls");
            fields.remove("call_cursors");
        }
        self.tx.execute(
            "INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary) VALUES (?1,?2,?3,?4,?5)
             ON CONFLICT(session_ref,run_id) DO UPDATE SET record=excluded.record, summary=excluded.summary",
            params![self.session_ref, run_id, seq, encode(record)?, summary.to_string()],
        )?;
        Ok(())
    }
    /// One run's record without its tool calls, as [`Tx::put_run`] stored it.
    pub fn run_summary<T: DeserializeOwned>(&self, run_id: &str) -> rusqlite::Result<Option<T>> {
        self.tx
            .query_row(
                "SELECT summary FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2",
                [self.session_ref, run_id],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .map(|t| decode(&t))
            .transpose()
    }
    /// Every run's record without its tool calls, oldest first.
    pub fn run_summaries<T: DeserializeOwned>(&self) -> rusqlite::Result<Vec<T>> {
        rows(
            self.tx,
            "SELECT summary FROM harness_runner_run WHERE session_ref=?1 ORDER BY seq",
            self.session_ref,
        )
    }
    pub fn runs<T: DeserializeOwned>(&self) -> rusqlite::Result<Vec<T>> {
        rows(
            self.tx,
            "SELECT record FROM harness_runner_run WHERE session_ref=?1 ORDER BY seq",
            self.session_ref,
        )
    }
    pub fn adopt<T: DeserializeOwned>(&self, send_id: &str) -> rusqlite::Result<Option<T>> {
        self.tx
            .query_row(
                "SELECT record FROM harness_runner_adopt WHERE session_ref=?1 AND send_id=?2",
                [self.session_ref, send_id],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .map(|t| decode(&t))
            .transpose()
    }
    pub fn put_adopt<T: Serialize>(&self, send_id: &str, record: &T) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT INTO harness_runner_adopt(session_ref,send_id,record) VALUES (?1,?2,?3)",
            params![self.session_ref, send_id, encode(record)?],
        )?;
        Ok(())
    }
    /// Queue a durable stream event; it is written with the rest of this transaction.
    pub fn event(&mut self, event: Value) {
        self.events.push(event);
    }
    pub fn tombstone(&self, lineage: &str, expired_at: u64) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_tombstone(session_ref,lineage,expired_at) VALUES (?1,?2,?3)",
            params![self.session_ref, lineage, expired_at as i64],
        )?;
        Ok(())
    }
    /// Whether `lineage`'s tombstone already records the host's copy as deleted.
    pub fn tombstone_host_deleted(&self, lineage: &str) -> rusqlite::Result<bool> {
        Ok(self
            .tx
            .query_row(
                "SELECT deleted FROM harness_runner_tombstone WHERE session_ref=?1 AND lineage=?2",
                params![self.session_ref, lineage],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .is_some_and(|deleted| deleted != 0))
    }
    pub fn tombstone_deleted(&self, lineage: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "UPDATE harness_runner_tombstone SET deleted=1 WHERE session_ref=?1 AND lineage=?2",
            params![self.session_ref, lineage],
        )?;
        Ok(())
    }
    /// Erase the session-owned tables, including event/error and adoption payloads.
    pub fn erase_content(&self) -> rusqlite::Result<()> {
        self.erase_session_tables()
    }
    /// Append the queued events. True when there were any, so the caller signals the
    /// session's subscribers once the transaction has committed.
    fn flush(self) -> rusqlite::Result<bool> {
        if self.events.is_empty() {
            return Ok(false);
        }
        if let Some(handle) = self.high_water {
            handle
                .admit(self.tx, crate::high_water::EVENT_LOG.name, 1)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        }
        let wal_seq: i64 = self.tx.query_row(
            "SELECT COALESCE(MAX(wal_seq),0)+1 FROM harness_runner_event WHERE session_ref=?1",
            [self.session_ref],
            |r| r.get(0),
        )?;
        for (index, event) in self.events.iter().enumerate() {
            self.tx.execute(
                "INSERT INTO harness_runner_event(session_ref,wal_seq,sub_index,event) VALUES (?1,?2,?3,?4)",
                params![self.session_ref, wal_seq, index as i64, encode(event)?],
            )?;
        }
        Ok(true)
    }
}

pub(crate) fn join_system(host: &str, plan: &str) -> String {
    if plan.is_empty() {
        host.to_owned()
    } else {
        format!("{host}\n\n{plan}")
    }
}

fn system_state(
    connection: &rusqlite::Connection,
    session_ref: &str,
    native_id: &str,
    model: &str,
) -> rusqlite::Result<(super::SessionRecord, Option<String>)> {
    // One SELECT keeps the session and prefix in the same snapshot without
    // reserving SQLite's write lock for an ordinary model request.
    let (record, lineage, frozen_model, prefix): (
        String,
        Option<String>,
        Option<String>,
        Option<String>,
    ) = connection.query_row(
        "SELECT s.record, f.lineage, f.model, f.host FROM harness_runner_session s
         LEFT JOIN harness_runner_system f ON f.session_ref=s.session_ref
         WHERE s.session_ref=?1",
        [session_ref],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )?;
    let session: super::SessionRecord = decode(&record)?;
    if session.expired_at.is_some()
        || !session
            .host
            .as_ref()
            .is_some_and(|h| h.native_id.0 == native_id)
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let prefix = match (lineage, frozen_model, prefix) {
        (Some(lineage), Some(frozen_model), Some(prefix))
            if lineage == session.lineage && frozen_model == model =>
        {
            Some(prefix)
        }
        _ => None,
    };
    Ok((session, prefix))
}

fn rows<T: DeserializeOwned>(
    tx: &Transaction<'_>,
    sql: &str,
    key: &str,
) -> rusqlite::Result<Vec<T>> {
    let mut query = tx.prepare(sql)?;
    let texts = query
        .query_map([key], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    texts.iter().map(|t| decode(t)).collect()
}

impl Store {
    /// Freeze only at a lineage or model boundary. Keeping the prefix separate from
    /// the changing session record avoids rewriting it as each model step completes.
    pub(crate) fn compose_system(
        &self,
        session_ref: &str,
        native_id: &str,
        model: &str,
        host: &str,
    ) -> Result<String, Error> {
        let (session, prefix) = self
            .db
            .with_conn(|c| system_state(c, session_ref, native_id, model))?;
        let (session, prefix) = if let Some(prefix) = prefix {
            (session, prefix)
        } else {
            self.write(session_ref, |tx| {
                // Another request may have frozen the prefix, or expired/replaced
                // the lineage, while this request waited for the write transaction.
                let (session, prefix) = system_state(tx.tx, session_ref, native_id, model)?;
                let prefix = match prefix {
                    Some(prefix) => prefix,
                    None => tx.refreeze_system(&session.lineage, model, host)?,
                };
                Ok((session, prefix))
            })?
        };
        Ok(join_system(
            &prefix,
            session
                .launch
                .bootstrap
                .system
                .as_deref()
                .unwrap_or_default(),
        ))
    }
    pub fn open(store: Arc<SqliteStore>) -> Result<Self, Error> {
        thalamus_harness::ledger::llm_runner::enable(&store)?;
        thalamus_harness::ledger::llm_runner::enable_window(&store)?;
        store.with_conn(|conn| {
            let invalid: bool = conn.query_row("SELECT EXISTS(
                SELECT 1 FROM harness_runner_lineage l LEFT JOIN harness_runner_window w USING(session_ref,lineage)
                WHERE (w.session_ref IS NOT NULL OR NOT EXISTS(SELECT 1 FROM harness_runner_session s WHERE s.session_ref=l.session_ref))
                AND (entry_count-COALESCE(first_ordinal,0) != (SELECT COUNT(*) FROM harness_runner_entry e WHERE e.session_ref=l.session_ref AND e.lineage=l.lineage)
                    OR (entry_count>COALESCE(first_ordinal,0) AND (
                        (SELECT MAX(ordinal) FROM harness_runner_entry e WHERE e.session_ref=l.session_ref AND e.lineage=l.lineage)!=entry_count-1
                        OR (SELECT MIN(ordinal) FROM harness_runner_entry e WHERE e.session_ref=l.session_ref AND e.lineage=l.lineage)!=COALESCE(first_ordinal,0)))))", [], |r| r.get(0))?;
            if invalid { return Err(rusqlite::Error::InvalidQuery); }
            Ok(())
        })?;
        // Lineages whose entries were stored before run summaries existed get them once
        // here, so no status or result read ever sees entries without their summaries.
        let stale: Vec<(String, String, u64)> = store.with_conn(|conn| {
            let mut query = conn.prepare("SELECT session_ref, lineage, entry_count FROM harness_runner_lineage l WHERE entry_count>0 AND projection_through IS NOT entry_count AND (EXISTS(SELECT 1 FROM harness_runner_window w WHERE w.session_ref=l.session_ref AND w.lineage=l.lineage) OR NOT EXISTS(SELECT 1 FROM harness_runner_session s WHERE s.session_ref=l.session_ref))")?;
            let stale = query.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?.collect();
            stale
        })?;
        for (session_ref, lineage, count) in stale {
            store.with_conn_fenced(|tx| {
                Tx {
                    tx,
                    session_ref: &session_ref,
                    events: Vec::new(),
                    high_water: None,
                }
                .rebuild_projections(&lineage, count)
            })?;
        }
        // Likewise, lineages whose entries were stored before the compaction facts
        // existed get their fact rows once here, so a model step never meets an entry
        // without one.
        let unfolded: Vec<(String, String, u64)> = store.with_conn(|conn| {
            let mut query = conn.prepare("SELECT session_ref, lineage, entry_count FROM harness_runner_lineage l WHERE entry_count>0 AND NOT EXISTS(SELECT 1 FROM harness_runner_entry_fact f WHERE f.session_ref=l.session_ref AND f.lineage=l.lineage AND f.ordinal=l.entry_count-1) AND (EXISTS(SELECT 1 FROM harness_runner_window w WHERE w.session_ref=l.session_ref AND w.lineage=l.lineage) OR NOT EXISTS(SELECT 1 FROM harness_runner_session s WHERE s.session_ref=l.session_ref))")?;
            let unfolded = query.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?.collect();
            unfolded
        })?;
        for (session_ref, lineage, count) in unfolded {
            store.with_conn_fenced(|tx| {
                Tx {
                    tx,
                    session_ref: &session_ref,
                    events: Vec::new(),
                    high_water: None,
                }
                .rebuild_compaction_facts(&lineage, count)
            })?;
        }
        retention::enable(&store)?;
        crate::bridge::shim::Journal::open(store.clone())?;
        user_commands::enable(&store)?;
        Ok(Self {
            db: store,
            high_water: None,
            signals: Arc::default(),
            event_reads: Arc::default(),
            #[cfg(test)]
            write_transactions: Arc::default(),
        })
    }
    pub fn with_high_water(mut self, handle: Arc<thalamus_high_water::HighWater>) -> Self {
        self.high_water = Some(handle);
        self
    }
    pub fn epoch(&self) -> Option<String> {
        self.high_water
            .as_ref()
            .and_then(|h| h.report().last_scrub_epoch.clone())
    }
    pub fn lineage_floor(&self) -> u64 {
        self.high_water
            .as_ref()
            .map_or(0, |h| h.floor(thalamus_high_water::LINEAGES.name))
    }
    pub fn moved_tags(&self, reference: &str) -> Result<bool, Error> {
        Ok(self
            .db
            .with_read(|conn| thalamus_harness::high_water::is_moved_reference(conn, reference))?)
    }
    fn sender(&self, session_ref: &str) -> watch::Sender<u64> {
        self.signals
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(session_ref.to_owned())
            .or_insert_with(|| watch::channel(0).0)
            .clone()
    }
    /// A receiver of `session_ref`'s change signal. It sees every bump made after it was
    /// created, so a reader that subscribes before reading never misses an append.
    pub fn changes(&self, session_ref: &str) -> watch::Receiver<u64> {
        self.sender(session_ref).subscribe()
    }
    pub(super) fn window_changed(&self, session_ref: &str) {
        self.sender(session_ref)
            .send_modify(|n| *n = n.wrapping_add(1));
    }
    #[cfg(test)]
    pub fn event_reads(&self) -> u64 {
        self.event_reads.load(Ordering::SeqCst)
    }
    #[cfg(test)]
    pub fn write_transactions(&self) -> u64 {
        self.write_transactions.load(Ordering::SeqCst)
    }
    /// Run `f` in one immediate transaction on `session_ref`'s records. The events it
    /// queues are appended before the commit.
    pub fn write<T>(
        &self,
        session_ref: &str,
        f: impl FnOnce(&mut Tx<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, Error> {
        #[cfg(test)]
        {
            self.write_transactions.fetch_add(1, Ordering::SeqCst);
            crate::step_cost::add(|totals| totals.store_write_transactions += 1);
        }
        let (value, appended) = self.db.with_conn_fenced(|tx| {
            let mut handle = Tx {
                tx,
                session_ref,
                events: Vec::new(),
                high_water: self.high_water.as_deref(),
            };
            let value = f(&mut handle)?;
            let appended = handle.flush()?;
            Ok((value, appended))
        })?;
        // `with_conn_fenced` has committed by the time it returns, so a woken subscriber
        // reads the events this write appended.
        if appended {
            self.sender(session_ref)
                .send_modify(|n| *n = n.wrapping_add(1));
        }
        Ok(value)
    }
    /// Run `f` as a journaled removal of `session_ref`: the removal is appended to the
    /// store's removals journal (`kind`, `ids`) and synced first, then `f` runs in the
    /// transaction that records it as applied. The write is fenced like [`Store::write`],
    /// and the events `f` queues are appended before the commit.
    pub fn remove<T>(
        &self,
        session_ref: &str,
        kind: &str,
        ids: Vec<String>,
        f: impl FnOnce(&mut Tx<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, Error> {
        #[cfg(test)]
        {
            self.write_transactions.fetch_add(1, Ordering::SeqCst);
            crate::step_cost::add(|totals| totals.store_write_transactions += 1);
        }
        // cortexkit-store's `remove` (from 0.4.1) is a fenced write: it checks the
        // writer's lease fence inside its own IMMEDIATE transaction before it appends
        // the record, and runs this erase in that same transaction. So a superseded
        // writer (an older process whose lease a newer one has taken) is refused
        // before anything reaches the journal, where the next open would replay it.
        // No fence check is added here, which is why the workspace requires 0.4.1: in
        // 0.4.0 `remove` appended first and did not fence the erase.
        let mut out = None;
        self.db
            .remove(kind, ids, |tx, _| {
                let mut handle = Tx {
                    tx,
                    session_ref,
                    events: Vec::new(),
                    high_water: self.high_water.as_deref(),
                };
                let value = f(&mut handle)?;
                out = Some((value, handle.flush()?));
                Ok(())
            })
            .map_err(|error| crate::removals::describe(&error))?;
        let (value, appended) = out.expect("a removal that committed ran its erase");
        if appended {
            self.sender(session_ref)
                .send_modify(|n| *n = n.wrapping_add(1));
        }
        Ok(value)
    }
    /// A read in one transaction, so the records it sees come from one snapshot.
    pub fn read<T>(
        &self,
        session_ref: &str,
        f: impl FnOnce(&mut Tx<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, Error> {
        self.write(session_ref, f)
    }
    /// Read a consistent snapshot without reserving a write lock or publishing events.
    pub fn snapshot<T>(
        &self,
        session_ref: &str,
        f: impl FnOnce(&Tx<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, Error> {
        Ok(self.db.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            let handle = Tx {
                tx: &tx,
                session_ref,
                events: Vec::new(),
                high_water: None,
            };
            f(&handle)
        })?)
    }
    pub fn last_cursor(&self, session_ref: &str) -> Result<Option<Cursor>, Error> {
        Ok(self.db.with_conn(|c| {
            c.query_row(
                "SELECT wal_seq, sub_index FROM harness_runner_event WHERE session_ref=?1 ORDER BY wal_seq DESC, sub_index DESC LIMIT 1",
                [session_ref],
                |r| Ok(Cursor { epoch: self.epoch(), wal_seq: r.get::<_, i64>(0)? as u64, sub_index: r.get::<_, i64>(1)? as u64 }),
            )
            .optional()
        })?)
    }
    /// Durable events strictly after `after` (from the first event when `None`), at most
    /// `limit` of them, in stream order.
    pub fn events_after(
        &self,
        session_ref: &str,
        after: Option<Cursor>,
        limit: usize,
    ) -> Result<Vec<(Cursor, Value)>, Error> {
        let (wal, sub) = after.map_or((0, -1), |c| (c.wal_seq as i64, c.sub_index as i64));
        self.event_reads.fetch_add(1, Ordering::SeqCst);
        Ok(self.db.with_conn(|c| {
            let mut query = c.prepare(
                "SELECT wal_seq, sub_index, event FROM harness_runner_event WHERE session_ref=?1 AND (wal_seq > ?2 OR (wal_seq = ?2 AND sub_index > ?3)) ORDER BY wal_seq, sub_index LIMIT ?4",
            )?;
            let rows = query
                .query_map(params![session_ref, wal, sub, limit as i64], |r| {
                    Ok((
                        Cursor {
                            epoch: self.epoch(),
                            wal_seq: r.get::<_, i64>(0)? as u64,
                            sub_index: r.get::<_, i64>(1)? as u64,
                        },
                        r.get::<_, String>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows.into_iter()
                .map(|(cursor, text)| Ok((cursor, decode(&text)?)))
                .collect()
        })?)
    }
    pub fn session_refs(&self) -> Result<Vec<String>, Error> {
        Ok(self.db.with_conn(|c| {
            // Leave malformed records to per-session recovery: decoding one bad
            // record here would prevent every other session from recovering.
            let mut query =
                c.prepare("SELECT session_ref FROM harness_runner_session s WHERE CASE WHEN json_valid(record) THEN (json_extract(record,'$.expired_at') IS NOT NULL OR EXISTS(SELECT 1 FROM harness_runner_window w WHERE w.session_ref=s.session_ref AND w.lineage=json_extract(s.record,'$.lineage'))) ELSE 1 END ORDER BY session_ref")?;
            let refs = query
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(refs)
        })?)
    }
    /// The expiry tombstone of `lineage`, as `(expired_at_ms, deleted)`. Expiry reads
    /// the same row inside its own transaction (`Tx::tombstone_host_deleted`).
    #[cfg(test)]
    pub fn tombstone(
        &self,
        session_ref: &str,
        lineage: &str,
    ) -> Result<Option<(u64, bool)>, Error> {
        Ok(self.db.with_conn(|c| {
            c.query_row(
                "SELECT expired_at, deleted FROM harness_runner_tombstone WHERE session_ref=?1 AND lineage=?2",
                [session_ref, lineage],
                |r| Ok((r.get::<_, i64>(0)? as u64, r.get::<_, i64>(1)? != 0)),
            )
            .optional()
        })?)
    }
}
