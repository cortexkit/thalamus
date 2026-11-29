//! Fork answers' records (llm-runner `fork_answer`, `runner::fork`): each fork a head's
//! caller prepared, each question asked on it with its stored answer, and who each head's
//! plan lets prepare forks.
//!
//! A fork's records live in their own namespace and tables, never in the head's session
//! records, so a fork never writes the head's transcript. A build that doesn't know the
//! namespace ignores it and still opens the store, so a rollback stays a plain swap.
use super::*;
use crate::runner::fork::{AskRecord, Flight, FlightRecord};
use crate::sqlite_integer::{read_u64, sql_i64};

pub(crate) const NAMESPACE: &str = "runner_forks";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_runner_fork (fork_id TEXT PRIMARY KEY, session_ref TEXT NOT NULL, child TEXT NOT NULL, record TEXT NOT NULL) WITHOUT ROWID;
CREATE INDEX harness_runner_fork_session ON harness_runner_fork(session_ref);
CREATE INDEX harness_runner_fork_child ON harness_runner_fork(child);
CREATE TABLE harness_runner_fork_ask (fork_id TEXT NOT NULL, ask_id TEXT NOT NULL, record TEXT NOT NULL, PRIMARY KEY(fork_id, ask_id)) WITHOUT ROWID;
CREATE TABLE harness_runner_fork_callers (session_ref TEXT PRIMARY KEY, callers TEXT NOT NULL) WITHOUT ROWID;",
}];

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner fork schema ahead".into());
    }
    Ok(())
}

/// What the billing roots file needs of a fork's record (`runner::fork::ForkRecord`).
#[derive(serde::Deserialize)]
struct BillingFork {
    fork_id: String,
    child: String,
    #[serde(default)]
    owner_principal: String,
    #[serde(default)]
    finished_at_ms: Option<u64>,
    #[serde(default)]
    child_deleted: bool,
}

/// Every fork child session still on the shared OpenCode 2 server, as the billing roots
/// file declares it. A child is listed from before it is created until it is deleted. A
/// Pi or Claude Code fork's session is on no server: its answers are billed by payer rows
/// alone.
pub(crate) fn billing_forks(
    conn: &rusqlite::Connection,
) -> rusqlite::Result<Vec<crate::runner::billing::ForkItem>> {
    let records = conn
        .prepare("SELECT f.record, f.session_ref, s.locator FROM harness_runner_fork f
                  LEFT JOIN harness_runner_content_source s ON s.session_ref=f.session_ref ORDER BY f.fork_id")?
        .query_map([], |row| {
            Ok((
                decode::<BillingFork>(&row.get::<_, String>(0)?)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?.as_deref().map(decode).transpose()?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(records
        .into_iter()
        .filter(|(fork, _, _)| {
            !fork.child_deleted && !crate::runner::fork::billed_by_rows(&fork.child)
        })
        .map(|(fork, parent, content)| crate::runner::billing::ForkItem {
            child: fork.child,
            fork_id: fork.fork_id,
            owner_principal: fork.owner_principal,
            finished: fork.finished_at_ms.is_some(),
            parent,
            content,
        })
        .collect())
}

impl Tx<'_> {
    /// The head's assistant row records the model and variant of its request. Find
    /// only its id at or before `at`, without reading any message body.
    pub(crate) fn fork_request_mid(
        &self,
        lineage: &str,
        at: &str,
    ) -> rusqlite::Result<Option<String>> {
        let Some(ordinal) = self.entry_ordinal(lineage, at)? else {
            return Ok(None);
        };
        self.tx
            .query_row(
                "SELECT mid FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 \
             AND role='assistant' AND origin='host' AND ordinal<=?3 ORDER BY ordinal DESC LIMIT 1",
                params![self.session_ref, lineage, sql_i64(ordinal)?],
                |row| row.get(0),
            )
            .optional()
    }

    /// The newest of the head's assistant rows at or before ordinal `through`, as
    /// `(mid, ordinal)`, without reading any message body. A fork's preparation walks these
    /// back from its base to find a request the host served.
    pub(crate) fn fork_reply_through(
        &self,
        lineage: &str,
        through: u64,
    ) -> rusqlite::Result<Option<(String, u64)>> {
        self.tx
            .query_row(
                "SELECT mid, ordinal FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 \
             AND role='assistant' AND origin='host' AND ordinal<=?3 ORDER BY ordinal DESC LIMIT 1",
                params![self.session_ref, lineage, sql_i64(through)?],
                |row| Ok((row.get(0)?, read_u64(row, 1)?)),
            )
            .optional()
    }

    /// Every fork's record, whichever head it belongs to.
    pub(crate) fn all_forks<T: DeserializeOwned>(&self) -> rusqlite::Result<Vec<T>> {
        self.tx
            .prepare("SELECT record FROM harness_runner_fork ORDER BY fork_id")?
            .query_map([], |row| row.get::<_, String>(0))?
            .map(|text| decode(&text?))
            .collect()
    }

    /// Fork `fork_id`'s record, whichever head it belongs to.
    pub(crate) fn fork<T: DeserializeOwned>(&self, fork_id: &str) -> rusqlite::Result<Option<T>> {
        self.tx
            .query_row(
                "SELECT record FROM harness_runner_fork WHERE fork_id=?1",
                params![fork_id],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .map(|text| decode(&text))
            .transpose()
    }

    /// Write fork `fork_id`'s record, on this transaction's session, served by child
    /// session `child`.
    pub(crate) fn put_fork<T: Serialize>(
        &self,
        fork_id: &str,
        child: &str,
        record: &T,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT INTO harness_runner_fork(fork_id,session_ref,child,record) VALUES (?1,?2,?3,?4) \
             ON CONFLICT(fork_id) DO UPDATE SET record=excluded.record",
            params![fork_id, self.session_ref, child, encode(record)?],
        )?;
        Ok(())
    }

    /// Every fork of this transaction's session.
    pub(crate) fn session_forks<T: DeserializeOwned>(&self) -> rusqlite::Result<Vec<T>> {
        self.tx
            .prepare(
                "SELECT record FROM harness_runner_fork WHERE session_ref=?1 ORDER BY fork_id",
            )?
            .query_map(params![self.session_ref], |row| row.get::<_, String>(0))?
            .map(|text| decode(&text?))
            .collect()
    }

    /// The fork child session `child` serves, if it serves one.
    pub(crate) fn fork_of_child(&self, child: &str) -> rusqlite::Result<Option<String>> {
        self.tx
            .query_row(
                "SELECT fork_id FROM harness_runner_fork WHERE child=?1",
                params![child],
                |row| row.get(0),
            )
            .optional()
    }

    /// Remove fork `fork_id` and every question asked on it.
    pub(crate) fn remove_fork(&self, fork_id: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_fork_ask WHERE fork_id=?1",
            params![fork_id],
        )?;
        self.tx.execute(
            "DELETE FROM harness_runner_fork WHERE fork_id=?1",
            params![fork_id],
        )?;
        Ok(())
    }

    /// The record of question `ask_id` on fork `fork_id`.
    pub(crate) fn fork_ask<T: DeserializeOwned>(
        &self,
        fork_id: &str,
        ask_id: &str,
    ) -> rusqlite::Result<Option<T>> {
        self.tx
            .query_row(
                "SELECT record FROM harness_runner_fork_ask WHERE fork_id=?1 AND ask_id=?2",
                params![fork_id, ask_id],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .map(|text| decode(&text))
            .transpose()
    }

    /// Write the record of question `ask_id` on fork `fork_id`.
    pub(crate) fn put_fork_ask<T: Serialize>(
        &self,
        fork_id: &str,
        ask_id: &str,
        record: &T,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT INTO harness_runner_fork_ask(fork_id,ask_id,record) VALUES (?1,?2,?3) \
             ON CONFLICT(fork_id,ask_id) DO UPDATE SET record=excluded.record",
            params![fork_id, ask_id, encode(record)?],
        )?;
        Ok(())
    }

    /// Change only the named attempt while it is still in flight. A delayed callback
    /// cannot change a stored answer or a later attempt under the same ask id.
    pub(crate) fn update_fork_flight(
        &self,
        flight: &Flight,
        update: impl FnOnce(&Self, &mut FlightRecord) -> rusqlite::Result<bool>,
    ) -> rusqlite::Result<bool> {
        let Some(mut ask) = self.fork_ask::<AskRecord>(&flight.fork_id, &flight.ask_id)? else {
            return Ok(false);
        };
        let Some(record) = ask.flight.as_mut().filter(|r| r.run_id == flight.run_id) else {
            return Ok(false);
        };
        if !update(self, record)? {
            return Ok(false);
        }
        self.put_fork_ask(&flight.fork_id, &flight.ask_id, &ask)?;
        Ok(true)
    }

    /// Every question asked on fork `fork_id`, as `(ask_id, record)`.
    pub(crate) fn fork_asks<T: DeserializeOwned>(
        &self,
        fork_id: &str,
    ) -> rusqlite::Result<Vec<(String, T)>> {
        self.tx
            .prepare("SELECT ask_id, record FROM harness_runner_fork_ask WHERE fork_id=?1 ORDER BY ask_id")?
            .query_map(params![fork_id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .map(|row| {
                let (ask_id, text) = row?;
                Ok((ask_id, decode(&text)?))
            })
            .collect()
    }

    /// The principals this transaction's session's newest accepted plan lets prepare
    /// forks (`fork_callers`), or `None` when none was recorded.
    pub(crate) fn fork_callers(&self) -> rusqlite::Result<Option<Vec<String>>> {
        self.tx
            .query_row(
                "SELECT callers FROM harness_runner_fork_callers WHERE session_ref=?1",
                params![self.session_ref],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .map(|text| decode(&text))
            .transpose()
    }

    /// Record the principals this transaction's session's newest accepted plan lets
    /// prepare forks.
    pub(crate) fn put_fork_callers(&self, callers: &[String]) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT INTO harness_runner_fork_callers(session_ref,callers) VALUES (?1,?2) \
             ON CONFLICT(session_ref) DO UPDATE SET callers=excluded.callers",
            params![self.session_ref, encode(&callers)?],
        )?;
        Ok(())
    }
}
