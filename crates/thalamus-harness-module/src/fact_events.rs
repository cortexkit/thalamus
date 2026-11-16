//! Durable, independently drained fact queues. Unacknowledged rows have no age or size
//! eviction; acknowledgement is the only operation that removes a queued body.
use crate::session_events::{Bus, Notice};
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension, Transaction};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::Duration;

pub(crate) const NAMESPACE: &str = "harness_fact_events";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[Migration] = &[Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_fact_outbox (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        event_name TEXT NOT NULL, event_id TEXT NOT NULL, body TEXT NOT NULL,
        published INTEGER NOT NULL DEFAULT 0,
        UNIQUE(event_name,event_id));
    CREATE INDEX harness_fact_pending ON harness_fact_outbox(event_name,seq) WHERE published=0;
    CREATE TABLE harness_fact_skipped (
        reason TEXT PRIMARY KEY, count INTEGER NOT NULL);",
}];

pub(crate) fn enable(store: &SqliteStore) -> Result<(), crate::Error> {
    if store.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("fact event schema ahead".into());
    }
    Ok(())
}

pub(crate) fn queue(tx: &Transaction<'_>, notice: &Notice) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO harness_fact_outbox(event_name,event_id,body) VALUES (?1,?2,?3)",
        params![notice.event_name, notice.event_key, notice.body],
    )?;
    Ok(())
}

fn skipped(tx: &Transaction<'_>, reason: &str) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO harness_fact_skipped(reason,count) VALUES (?1,1)
        ON CONFLICT(reason) DO UPDATE SET count=count+1",
        [reason],
    )?;
    tracing::warn!(target: "fact_events", reason, "routing fact kept on the direct call only");
    Ok(())
}

/// Preserve routing's existing RPC parameters exactly, or keep the whole fact off
/// the bus. HTTP header values are untrusted plugin input; never redact them into
/// a different routing fact.
pub(crate) fn route(
    tx: &Transaction<'_>,
    event_id: &str,
    op: &str,
    params: &Value,
) -> rusqlite::Result<()> {
    if let Some(headers) = params.get("headers") {
        let Some(headers) = headers.as_object() else {
            return skipped(tx, "header_shape");
        };
        for (name, value) in headers {
            if !header_name(name) {
                return skipped(tx, "header_name");
            }
            if !value.as_str().is_some_and(header_value) {
                return skipped(tx, "header_value");
            }
        }
    }
    let body = json!({"op":op,"params":params}).to_string();
    if body.len() > 4096 {
        return skipped(tx, "body_too_large");
    }
    queue(
        tx,
        &Notice::fact(crate::session_events::ROUTE_FACT, event_id.into(), body),
    )
}

fn header_name(name: &str) -> bool {
    name == "retry-after"
        || name == "retry-after-ms"
        || name.starts_with("anthropic-ratelimit-")
        || name.starts_with("x-ratelimit-")
}

fn header_value(value: &str) -> bool {
    (value.bytes().any(|b| b.is_ascii_digit())
        && value.bytes().filter(|b| *b == b'.').count() <= 1
        && value.bytes().all(|b| b.is_ascii_digit() || b == b'.'))
        || ((1..=64).contains(&value.len())
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b)))
        || (value
            .as_bytes()
            .get(10)
            .is_some_and(|b| matches!(b, b'T' | b't'))
            && value
                .bytes()
                .all(|b| b.is_ascii_digit() || b"-+.:TtZz".contains(&b))
            && value.parse::<jiff::Timestamp>().is_ok())
}

pub(crate) struct Publisher {
    store: Arc<SqliteStore>,
    kind: &'static str,
    failures: AtomicU64,
    published: AtomicU64,
}

impl Publisher {
    pub(crate) fn open(
        store: Arc<SqliteStore>,
        kind: &'static str,
    ) -> Result<Arc<Self>, crate::Error> {
        enable(&store)?;
        Ok(Arc::new(Self {
            store,
            kind,
            failures: AtomicU64::new(0),
            published: AtomicU64::new(0),
        }))
    }

    pub(crate) fn start(self: &Arc<Self>, bus: Arc<crate::session_events::live::LiveBus>) {
        let weak = Arc::downgrade(self);
        // Each kind has its own task and timeout. A failed head never prevents another
        // kind (or session notices) from attempting its own head on the shared bus.
        tokio::spawn(async move {
            loop {
                let Some(publisher) = weak.upgrade() else {
                    break;
                };
                let sent = publisher.flush_one(bus.as_ref()).await;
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

    async fn deliver(&self, bus: &dyn Bus) -> Result<bool, crate::Error> {
        let store = self.store.clone();
        let kind = self.kind;
        let next = tokio::task::spawn_blocking(move || store.with_read(|conn| {
            conn.query_row("SELECT event_id,body FROM harness_fact_outbox WHERE event_name=?1 AND published=0 ORDER BY seq LIMIT 1", [kind],
                |r| Ok(Notice::fact(kind, r.get(0)?, r.get(1)?))).optional()
        })).await??;
        let Some(notice) = next else {
            return Ok(false);
        };
        tokio::time::timeout(Duration::from_secs(3), bus.publish(&notice))
            .await
            .map_err(|_| "fact publish timeout")?
            .map_err(|_| "fact publish failed")?;
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || store.with_conn_fenced(|tx| {
            // Keep a compact tombstone so reoffering an already published fact cannot
            // enqueue it again after its source outbox forgets it. Only acknowledged
            // bodies are discarded.
            tx.execute("UPDATE harness_fact_outbox SET published=1,body='' WHERE event_name=?1 AND event_id=?2", params![kind,notice.event_key])?;
            Ok(())
        })).await??;
        self.published.fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }

    pub(crate) async fn flush_one(&self, bus: &dyn Bus) -> bool {
        match self.deliver(bus).await {
            Ok(sent) => sent,
            Err(_) => {
                self.failures.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(target: "fact_events", kind=self.kind, reason="publish_failed", "fact remains queued");
                false
            }
        }
    }

    pub(crate) fn snapshot(&self) -> Value {
        let pending = self
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM harness_fact_outbox WHERE event_name=?1 AND published=0",
                    [self.kind],
                    |r| r.get::<_, u64>(0),
                )
            })
            .ok();
        let skipped = self
            .store
            .with_read(|conn| {
                let mut stmt =
                    conn.prepare("SELECT reason,count FROM harness_fact_skipped ORDER BY reason")?;
                let rows =
                    stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, u64>(1)?)))?;
                rows.collect::<rusqlite::Result<std::collections::BTreeMap<_, _>>>()
            })
            .ok();
        json!({"pending":pending,"published":self.published.load(Ordering::Relaxed),
            "failures":self.failures.load(Ordering::Relaxed),"call_only":skipped})
    }

    pub(crate) fn kind(&self) -> &'static str {
        self.kind
    }
}

#[cfg(test)]
mod tests;
