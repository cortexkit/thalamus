//! Independently drained, bounded fact streams backed by committed source records.
use crate::session_events::{Bus, Notice};
use crate::sqlite_integer::{read_u64, sql_i64};
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension, Transaction};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex,
};
use std::time::Duration;

const NAMESPACE: &str = "harness_fact_events";
const VERSION: u32 = 1;
const PENDING_CAP: u64 = 50_000;
const BATCH_SIZE: usize = 64;
const HOUR_MS: u64 = 60 * 60 * 1_000;
const PUBLISHED_RETENTION_MS: u64 = 24 * HOUR_MS;
const MIGRATIONS: &[Migration] = &[Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_fact_outbox (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        event_name TEXT NOT NULL, event_id TEXT NOT NULL, body TEXT NOT NULL,
        published INTEGER NOT NULL DEFAULT 0,
        published_at_ms INTEGER,
        UNIQUE(event_name,event_id));
    CREATE INDEX harness_fact_pending ON harness_fact_outbox(event_name,seq) WHERE published=0;
    CREATE INDEX harness_fact_published ON harness_fact_outbox(event_name,published_at_ms) WHERE published=1;
    CREATE TABLE harness_fact_skipped (
        event_name TEXT NOT NULL, reason TEXT NOT NULL, count INTEGER NOT NULL,
        PRIMARY KEY(event_name,reason));
    CREATE TABLE harness_fact_metrics (
        event_name TEXT PRIMARY KEY, pending INTEGER NOT NULL DEFAULT 0,
        dropped INTEGER NOT NULL DEFAULT 0, warned_dropped INTEGER NOT NULL DEFAULT 0,
        last_warn_ms INTEGER);",
}];

pub(crate) fn enable_payer(store: &SqliteStore) -> Result<(), crate::Error> {
    if store.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("fact event schema ahead".into());
    }
    Ok(())
}

pub(crate) fn send_kinds(store: &SqliteStore) -> Result<Vec<String>, crate::Error> {
    Ok(store.with_read(|conn| {
        let mut stmt = conn.prepare(
            "SELECT event_name FROM harness_fact_metrics WHERE event_name LIKE 'send_state.%'
             UNION SELECT event_name FROM harness_fact_skipped WHERE event_name LIKE 'send_state.%'",
        )?;
        let rows = stmt.query_map([], |r| r.get(0))?.collect();
        rows
    })?)
}

pub(crate) fn start_send_publishers(
    store: Arc<SqliteStore>,
    bus: Arc<dyn Bus>,
    health: &Arc<crate::health::Health>,
) {
    let health = Arc::downgrade(health);
    tokio::spawn(async move {
        let mut started = std::collections::BTreeSet::new();
        loop {
            let Some(health) = health.upgrade() else {
                break;
            };
            let read_store = store.clone();
            let kinds = tokio::task::spawn_blocking(move || send_kinds(&read_store)).await;
            match kinds {
                Ok(Ok(kinds)) => {
                    for kind in kinds {
                        if started.contains(&kind) {
                            continue;
                        }
                        match Publisher::open(store.clone(), &kind) {
                            Ok(publisher) => {
                                // Discover committed kinds, not readers. A sender without a
                                // bus consumer retries independently of every other stream.
                                publisher.start(bus.clone());
                                health.fact_events(publisher);
                                started.insert(kind);
                            }
                            Err(error) => {
                                tracing::warn!(target: "fact_events", %kind, %error, "send-state publisher unavailable")
                            }
                        }
                    }
                }
                result => {
                    tracing::warn!(target: "fact_events", ?result, "send-state discovery unavailable")
                }
            }
            drop(health);
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
}

pub(crate) fn queue(tx: &Transaction<'_>, notice: &Notice) -> rusqlite::Result<()> {
    let inserted = tx.execute(
        "INSERT OR IGNORE INTO harness_fact_outbox(event_name,event_id,body) VALUES (?1,?2,?3)",
        params![notice.event_name, notice.event_key, notice.body],
    )?;
    if inserted == 0 {
        return Ok(());
    }
    tx.execute(
        "INSERT INTO harness_fact_metrics(event_name,pending) VALUES (?1,1)
        ON CONFLICT(event_name) DO UPDATE SET pending=pending+1",
        [&notice.event_name],
    )?;
    let pending: u64 = tx.query_row(
        "SELECT pending FROM harness_fact_metrics WHERE event_name=?1",
        [&notice.event_name],
        |r| read_u64(r, 0),
    )?;
    if pending > PENDING_CAP {
        // Routing retains its direct outbox row until this stream copy is acknowledged;
        // a missing copy falls back to RPC. Send-state readers can still reread current
        // status when an older notice has been dropped.
        tx.execute("DELETE FROM harness_fact_outbox WHERE seq IN
            (SELECT seq FROM harness_fact_outbox WHERE event_name=?1 AND published=0 ORDER BY seq LIMIT ?2)",
            params![notice.event_name,sql_i64(pending-PENDING_CAP)?])?;
        tx.execute(
            "UPDATE harness_fact_metrics SET pending=?2,dropped=dropped+?3 WHERE event_name=?1",
            params![
                notice.event_name,
                sql_i64(PENDING_CAP)?,
                sql_i64(pending - PENDING_CAP)?
            ],
        )?;
    }
    Ok(())
}

fn warn_dropped(store: &SqliteStore, kind: &str, now_ms: u64) -> Result<bool, crate::Error> {
    let due = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT dropped>warned_dropped AND (last_warn_ms IS NULL OR ?2-last_warn_ms>=?3)
         FROM harness_fact_metrics WHERE event_name=?1",
                params![kind, sql_i64(now_ms)?, sql_i64(HOUR_MS)?],
                |r| r.get::<_, bool>(0),
            )
            .optional()
        })?
        .unwrap_or(false);
    if !due {
        return Ok(false);
    }
    // Record the warning's watermark before logging, outside the enqueue transaction:
    // a rolled-back source write must not emit a drop warning or consume its hour.
    let dropped = store.with_conn_fenced(|tx|tx.query_row(
        "UPDATE harness_fact_metrics SET last_warn_ms=?2,warned_dropped=dropped
         WHERE event_name=?1 AND dropped>warned_dropped AND (last_warn_ms IS NULL OR ?2-last_warn_ms>=?3)
         RETURNING dropped",params![kind,sql_i64(now_ms)?,sql_i64(HOUR_MS)?],|r|read_u64(r, 0)).optional())?;
    if let Some(dropped) = dropped {
        tracing::warn!(target: "fact_events", kind, dropped, reason="pending_cap", "oldest stream copies dropped; durable source retains the facts");
    }
    Ok(dropped.is_some())
}

pub(crate) fn skipped(tx: &Transaction<'_>, kind: &str, reason: &str) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO harness_fact_skipped(event_name,reason,count) VALUES (?1,?2,1)
        ON CONFLICT(event_name,reason) DO UPDATE SET count=count+1",
        [kind, reason],
    )?;
    Ok(())
}

struct SkipWarning {
    count: u64,
    at_ms: u64,
}

type SkipWarnings = Mutex<BTreeMap<String, SkipWarning>>;

fn warn_skipped(
    store: &SqliteStore,
    kind: &str,
    warnings: &SkipWarnings,
    now_ms: u64,
) -> Result<usize, crate::Error> {
    // Read only committed counts: rolled-back source writes must neither warn nor
    // consume an hour. Counts survive restarts; warning watermarks are process-local.
    let counts = store.with_read(|conn| {
        let mut stmt = conn.prepare(
            "SELECT reason,count FROM harness_fact_skipped WHERE event_name=?1 ORDER BY reason",
        )?;
        let rows = stmt.query_map([kind], |r| Ok((r.get::<_, String>(0)?, read_u64(r, 1)?)))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    })?;
    let mut warnings = warnings.lock().unwrap_or_else(|p| p.into_inner());
    let mut emitted = 0;
    for (reason, count) in counts {
        if warnings
            .get(&reason)
            .is_some_and(|last| count <= last.count || now_ms.saturating_sub(last.at_ms) < HOUR_MS)
        {
            continue;
        }
        warnings.insert(
            reason.clone(),
            SkipWarning {
                count,
                at_ms: now_ms,
            },
        );
        if kind == crate::session_events::ROUTE_FACT {
            tracing::warn!(target: "fact_events", kind, count, reason, "routing facts kept on the direct call only");
        } else {
            tracing::warn!(target: "fact_events", kind, count, reason, "send-state notice refused; durable source is unchanged");
        }
        emitted += 1;
    }
    Ok(emitted)
}

/// Filter untrusted provider headers on the bus copy only. Routing currently reads
/// anthropic-ratelimit-unified-{5h,7d}-{utilization,reset} as decimals; the prefix
/// allowlist also permits future decimal rate-limit readings. The direct call keeps
/// every header, and all other fact members (including upstream_origin) stay intact.
pub(crate) fn route(
    tx: &Transaction<'_>,
    event_id: &str,
    op: &str,
    params: &Value,
) -> rusqlite::Result<()> {
    let mut bus_params = params.clone();
    if let Some(headers) = params.get("headers") {
        let Some(headers) = headers.as_object() else {
            return skipped(tx, crate::session_events::ROUTE_FACT, "header_shape");
        };
        bus_params["headers"] = Value::Object(
            headers
                .iter()
                .filter(|(name, value)| {
                    header_name(name) && value.as_str().is_some_and(header_value)
                })
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect(),
        );
    }
    let body = json!({"op":op,"params":bus_params}).to_string();
    if body.len() > 4096 {
        return skipped(tx, crate::session_events::ROUTE_FACT, "body_too_large");
    }
    queue(
        tx,
        &Notice::fact(crate::session_events::ROUTE_FACT, event_id.into(), body),
    )
}

/// Only Anthropic rate-limit names may travel in the stream copy.
fn header_name(name: &str) -> bool {
    name.starts_with("anthropic-ratelimit-")
}

/// A decimal number: digits with at most one point.
fn header_value(value: &str) -> bool {
    value.bytes().any(|b| b.is_ascii_digit())
        && value.bytes().filter(|b| *b == b'.').count() <= 1
        && value.bytes().all(|b| b.is_ascii_digit() || b == b'.')
}

pub(crate) struct Publisher {
    store: Arc<SqliteStore>,
    kind: Arc<str>,
    failures: AtomicU64,
    published: AtomicU64,
    running: Arc<AtomicBool>,
    last_prune_ms: AtomicU64,
    failed_event: Mutex<Option<String>>,
    skip_warnings: Arc<SkipWarnings>,
    changed: tokio::sync::watch::Sender<()>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Delivery {
    Acknowledged,
    Pending,
    Unavailable,
}

impl Publisher {
    pub(crate) fn open(store: Arc<SqliteStore>, kind: &str) -> Result<Arc<Self>, crate::Error> {
        crate::store_schema::migrate_main(&store)?;
        Ok(Arc::new(Self {
            store,
            kind: kind.into(),
            failures: AtomicU64::new(0),
            published: AtomicU64::new(0),
            running: Arc::new(AtomicBool::new(false)),
            last_prune_ms: AtomicU64::new(0),
            failed_event: Mutex::new(None),
            skip_warnings: Arc::new(Mutex::new(BTreeMap::new())),
            changed: tokio::sync::watch::channel(()).0,
        }))
    }

    pub(crate) fn start(self: &Arc<Self>, bus: Arc<dyn Bus>) {
        if self.running.swap(true, Ordering::SeqCst) {
            return;
        }
        let weak = Arc::downgrade(self);
        let running = self.running.clone();
        struct Running(Arc<AtomicBool>, tokio::sync::watch::Sender<()>);
        impl Drop for Running {
            fn drop(&mut self) {
                self.0.store(false, Ordering::SeqCst);
                self.1.send_replace(());
            }
        }
        let running = Running(running, self.changed.clone());
        // Each kind has its own task and timeout. A failed head never prevents another
        // kind (or session notices) from attempting its own head.
        tokio::spawn(async move {
            let _running = running;
            loop {
                let Some(publisher) = weak.upgrade() else {
                    break;
                };
                let sent = publisher.flush_batch(bus.as_ref()).await;
                drop(publisher);
                tokio::time::sleep(if sent {
                    Duration::from_millis(1)
                } else {
                    Duration::from_secs(1)
                })
                .await;
            }
        });
    }

    /// "No bus" means no running drainer is attached, not a credential outage.
    pub(crate) fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    /// Only a persisted bus acknowledgement permits routing to discard its durable
    /// direct row. Missing, rejected or stopped stream copies must use RPC instead.
    pub(crate) fn delivery(&self, event_id: &str) -> Result<Delivery, crate::Error> {
        let published = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT published FROM harness_fact_outbox WHERE event_name=?1 AND event_id=?2",
                params![self.kind, event_id],
                |row| row.get::<_, bool>(0),
            )
            .optional()
        })?;
        Ok(match published {
            Some(true) => Delivery::Acknowledged,
            Some(false)
                if self.is_running()
                    && self
                        .failed_event
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .as_deref()
                        != Some(event_id) =>
            {
                Delivery::Pending
            }
            _ => Delivery::Unavailable,
        })
    }

    pub(crate) fn delivery_changes(&self) -> tokio::sync::watch::Receiver<()> {
        self.changed.subscribe()
    }

    #[cfg(test)]
    pub(crate) fn set_running_for_test(&self, running: bool) {
        self.running.store(running, Ordering::SeqCst);
        self.changed.send_replace(());
    }

    async fn prune(&self, now_ms: u64) -> Result<(), crate::Error> {
        if now_ms.saturating_sub(self.last_prune_ms.load(Ordering::Relaxed)) < HOUR_MS {
            return Ok(());
        }
        let store = self.store.clone();
        let kind = self.kind.clone();
        tokio::task::spawn_blocking(move || store.with_conn_fenced(|tx| {
            // Twenty-four hours exceeds the server's duplicate window. A source that
            // reoffers an older id is deduplicated by the reader's event id instead.
            tx.execute("DELETE FROM harness_fact_outbox WHERE event_name=?1 AND published=1 AND published_at_ms<?2",
                params![kind.as_ref(),sql_i64(now_ms.saturating_sub(PUBLISHED_RETENTION_MS))?])?;
            Ok(())
        })).await??;
        self.last_prune_ms.store(now_ms, Ordering::Relaxed);
        Ok(())
    }

    async fn deliver(&self, bus: &dyn Bus) -> Result<(usize, bool), crate::Error> {
        let store = self.store.clone();
        let kind = self.kind.clone();
        let skip_warnings = self.skip_warnings.clone();
        tokio::task::spawn_blocking(move || {
            let now_ms = crate::now().0;
            warn_dropped(&store, &kind, now_ms)?;
            warn_skipped(&store, &kind, &skip_warnings, now_ms)
        })
        .await??;
        self.prune(crate::now().0).await?;
        let store = self.store.clone();
        let kind = self.kind.clone();
        let batch = tokio::task::spawn_blocking(move || store.with_read(|conn| {
            let mut stmt = conn.prepare("SELECT event_id,body FROM harness_fact_outbox WHERE event_name=?1 AND published=0 ORDER BY seq LIMIT ?2")?;
            let rows = stmt.query_map(params![kind.as_ref(),sql_i64(BATCH_SIZE)?], |r| Ok(Notice::fact(&kind,r.get(0)?,r.get(1)?)))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })).await??;
        let mut acked = Vec::new();
        let mut failed = false;
        for notice in batch {
            if !matches!(
                tokio::time::timeout(Duration::from_secs(3), bus.publish(&notice)).await,
                Ok(Ok(()))
            ) {
                *self.failed_event.lock().unwrap_or_else(|p| p.into_inner()) =
                    Some(notice.event_key.clone());
                self.changed.send_replace(());
                failed = true;
                break;
            }
            acked.push(notice.event_key);
        }
        if acked.is_empty() {
            return Ok((0, failed));
        }
        let acknowledged = acked.clone();
        let store = self.store.clone();
        let kind = self.kind.clone();
        let count = tokio::task::spawn_blocking(move || store.with_conn_fenced(|tx| {
            let mut count = 0;
            for id in &acked {
                count += tx.execute("UPDATE harness_fact_outbox SET published=1,published_at_ms=?3,body='' WHERE event_name=?1 AND event_id=?2 AND published=0",
                    params![kind.as_ref(),id,sql_i64(crate::now().0)?])?;
            }
            tx.execute("UPDATE harness_fact_metrics SET pending=pending-?2 WHERE event_name=?1",params![kind.as_ref(),sql_i64(count)?])?;
            Ok(count)
        })).await??;
        self.published.fetch_add(count as u64, Ordering::Relaxed);
        let mut failed_event = self.failed_event.lock().unwrap_or_else(|p| p.into_inner());
        if failed_event
            .as_ref()
            .is_some_and(|id| acknowledged.contains(id))
        {
            *failed_event = None;
        }
        self.changed.send_replace(());
        Ok((count, failed))
    }

    pub(crate) async fn flush_batch(&self, bus: &dyn Bus) -> bool {
        match self.deliver(bus).await {
            Ok((sent, failed)) => {
                if failed {
                    self.failure();
                }
                sent > 0
            }
            Err(_) => {
                self.failure();
                false
            }
        }
    }

    fn failure(&self) {
        self.failures.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(target: "fact_events", kind=%self.kind, reason="publish_failed", "unacknowledged facts remain queued");
    }

    pub(crate) fn snapshot(&self) -> Value {
        let counts = self
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT pending,dropped FROM harness_fact_metrics WHERE event_name=?1",
                    [self.kind.as_ref()],
                    |r| Ok((read_u64(r, 0)?, read_u64(r, 1)?)),
                )
                .optional()
                .map(|counts| counts.unwrap_or((0, 0)))
            })
            .ok();
        let skipped = self
            .store
            .with_read(|conn| {
                let mut stmt =
                    conn.prepare("SELECT reason,count FROM harness_fact_skipped WHERE event_name=?1 ORDER BY reason")?;
                let rows =
                    stmt.query_map([self.kind.as_ref()], |r| Ok((r.get::<_, String>(0)?, read_u64(r, 1)?)))?;
                rows.collect::<rusqlite::Result<std::collections::BTreeMap<_, _>>>()
            })
            .ok();
        json!({"pending":counts.map(|c|c.0),"dropped":counts.map(|c|c.1),"published":self.published.load(Ordering::Relaxed),
            "failures":self.failures.load(Ordering::Relaxed),"call_only":skipped})
    }

    pub(crate) fn kind(&self) -> &str {
        &self.kind
    }
}

#[cfg(test)]
mod tests;
