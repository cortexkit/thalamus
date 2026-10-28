//! Durable receipts for the apps' sends, so a repeat is answered and never sent twice.
//!
//! Ported from prefrontal-core's phone-message table (prefrontal `6b36afc14`,
//! `crates/prefrontal-core-store/src/phone_message.rs` and
//! `migrations/280_phone_message.sql`): one row per session and `clientMessageId`,
//! with the digest of the content it was accepted for, the receipt it was answered
//! with, and its age. Core also kept a host message id and attachment digests on the
//! row; the runner now keeps the app's id on the user entry itself, and attachments
//! arrive in a later change, so neither column is carried over.

use std::sync::Arc;

use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension};
use serde_json::Value;

/// The chain `--migration-chains` reports, so the deploy check sees this table.
pub(crate) const NAMESPACE: &str = "harness_app_send";
pub(crate) const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "
CREATE TABLE harness_app_send (
    session TEXT NOT NULL,
    client_message_id TEXT NOT NULL,
    content_digest TEXT NOT NULL,
    mode TEXT NOT NULL,
    send_id TEXT NOT NULL,
    receipt_json TEXT NOT NULL,
    follow_until INTEGER,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (session, client_message_id)
);
CREATE INDEX harness_app_send_age ON harness_app_send(created_at);
CREATE INDEX harness_app_send_followed ON harness_app_send(follow_until) WHERE follow_until IS NOT NULL;",
}];

/// The apps retry a send for up to 47 hours, so a receipt answers repeats for 48.
/// A repeat after that is treated as a new send; the runner's own `send_id`
/// check still keeps it from being delivered twice.
pub const RETENTION_MS: i64 = 48 * 60 * 60 * 1000;

/// Rows removed per prune statement, as core's retention pass removes them: a
/// bounded statement never holds the store's writer for long.
pub const PRUNE_CHUNK: usize = 128;

/// One stored send, as a repeat finds it.
#[derive(Debug, Clone, PartialEq)]
pub struct Stored {
    pub digest: String,
    pub mode: String,
    pub send_id: String,
    pub receipt: Value,
    /// Set while a worker steer is held by the runner and not yet delivered or
    /// expired: the time after which the runner must have settled it.
    pub follow_until: Option<i64>,
}

/// A stored worker steer the runner held and no follow-up has settled yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Followed {
    pub session: String,
    pub client_message_id: String,
    pub send_id: String,
    pub follow_until: i64,
}

pub struct Receipts(Arc<SqliteStore>, Arc<super::send_queue::SendQueue>);

impl Receipts {
    /// Opens the receipts and, beside them in the same store, the list of sends
    /// not yet delivered.
    pub fn open(store: Arc<SqliteStore>) -> Result<Arc<Self>, crate::Error> {
        if store.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
            return Err("harness_app_send_schema_ahead".into());
        }
        let queue = super::send_queue::SendQueue::open(store.clone())?;
        Ok(Arc::new(Self(store, queue)))
    }

    /// The sends accepted and not yet delivered, and those that ended unsent.
    pub fn queue(&self) -> &Arc<super::send_queue::SendQueue> {
        &self.1
    }

    /// The receipt for this message, unless it is older than [`RETENTION_MS`].
    pub fn get(&self, session: &str, id: &str, now: i64) -> Result<Option<Stored>, crate::Error> {
        let row = self.0.with_read(|conn| {
            conn.query_row(
                "SELECT content_digest,mode,send_id,receipt_json,follow_until FROM harness_app_send \
                 WHERE session=?1 AND client_message_id=?2 AND created_at>=?3",
                params![session, id, now.saturating_sub(RETENTION_MS)],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, Option<i64>>(4)?,
                    ))
                },
            )
            .optional()
        })?;
        row.map(|(digest, mode, send_id, receipt, follow_until)| {
            Ok(Stored {
                digest,
                mode,
                send_id,
                receipt: serde_json::from_str(&receipt)?,
                follow_until,
            })
        })
        .transpose()
    }

    /// Record the first receipt. An expired row for the same message is replaced:
    /// past retention the id names a new send.
    #[allow(clippy::too_many_arguments)]
    pub fn record(
        &self,
        session: &str,
        id: &str,
        digest: &str,
        mode: &str,
        send_id: &str,
        receipt: &Value,
        follow_until: Option<i64>,
        now: i64,
    ) -> Result<(), crate::Error> {
        self.0.with_conn(|conn| {
            conn.execute(
                "INSERT INTO harness_app_send(session,client_message_id,content_digest,mode,send_id,receipt_json,follow_until,created_at) \
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8) \
                 ON CONFLICT(session,client_message_id) DO UPDATE SET content_digest=excluded.content_digest,mode=excluded.mode,\
                 send_id=excluded.send_id,receipt_json=excluded.receipt_json,follow_until=excluded.follow_until,created_at=excluded.created_at \
                 WHERE harness_app_send.created_at < ?9",
                params![session, id, digest, mode, send_id, receipt.to_string(), follow_until, now, now.saturating_sub(RETENTION_MS)],
            )
        })?;
        Ok(())
    }

    /// Settle a followed send: a changed final receipt replaces the first one, and
    /// the send is no longer followed either way.
    pub fn settle(
        &self,
        session: &str,
        id: &str,
        receipt: Option<&Value>,
    ) -> Result<(), crate::Error> {
        self.0.with_conn(|conn| {
            conn.execute(
                "UPDATE harness_app_send SET receipt_json=COALESCE(?3,receipt_json), follow_until=NULL WHERE session=?1 AND client_message_id=?2",
                params![session, id, receipt.map(Value::to_string)],
            )
        })?;
        Ok(())
    }

    /// Up to `limit` sends still followed, the earliest deadline first.
    pub fn followed(&self, limit: usize) -> Result<Vec<Followed>, crate::Error> {
        Ok(self.0.with_read(|conn| {
            conn.prepare(
                "SELECT session,client_message_id,send_id,follow_until FROM harness_app_send \
                 WHERE follow_until IS NOT NULL ORDER BY follow_until LIMIT ?1",
            )?
            .query_map([limit as i64], |row| {
                Ok(Followed {
                    session: row.get(0)?,
                    client_message_id: row.get(1)?,
                    send_id: row.get(2)?,
                    follow_until: row.get(3)?,
                })
            })?
            .collect()
        })?)
    }

    /// Remove at most [`PRUNE_CHUNK`] rows older than [`RETENTION_MS`], oldest first.
    pub fn prune(&self, now: i64) -> Result<usize, crate::Error> {
        Ok(self.0.with_conn(|conn| {
            conn.execute(
                "DELETE FROM harness_app_send WHERE rowid IN (SELECT rowid FROM harness_app_send WHERE created_at < ?1 ORDER BY created_at LIMIT ?2)",
                params![now.saturating_sub(RETENTION_MS), PRUNE_CHUNK as i64],
            )
        })?)
    }
}
