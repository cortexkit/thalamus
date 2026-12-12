//! The edits a view applies to a session's stored messages, and the namespace of an earlier
//! shim's step journal.
//!
//! Nothing writes the earlier step journal any more. Its tables remain so retention
//! can erase the rows older builds wrote.
#[cfg(any(test, feature = "test-seams"))]
use crate::Error;
#[cfg(any(test, feature = "test-seams"))]
use cortexkit_store::SqliteStore;
#[cfg(any(test, feature = "test-seams"))]
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use serde_json::Value;
#[cfg(any(test, feature = "test-seams"))]
use std::sync::Arc;

/// Which string of a part a text edit changes: a text or reasoning part's `text`, or a
/// tool part's result text: `state.output`, or for a failed call the string OpenCode
/// sends as its result (`state.metadata.output` after an interruption, else
/// `state.error`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Field {
    #[default]
    Text,
    Output,
}

/// One change the shim applies to the host's message array. Ranges use session-wide,
/// half-open ordinals; part edits and recovery suppressions use native message ids.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Edit {
    Insert {
        anchor_mid: String,
        position: InsertPosition,
        messages: Vec<Value>,
    },
    /// Removes messages whose ordinals are in `from..to`.
    Drop { from: u64, to: u64 },
    /// Replaces that range with the given messages, for example a summary head.
    Replace {
        from: u64,
        to: u64,
        messages: Vec<Value>,
    },
    /// Hides a crash-suppressed host message that was never assigned an ordinal.
    RemoveMessage { mid: String },
    Prepend {
        mid: String,
        part: u32,
        text: String,
        #[serde(default)]
        field: Field,
    },
    Append {
        mid: String,
        part: u32,
        text: String,
        #[serde(default)]
        field: Field,
    },
    ReplaceText {
        mid: String,
        part: u32,
        text: String,
        #[serde(default)]
        field: Field,
    },
    /// Removes one part, such as a signed reasoning block.
    RemovePart { mid: String, part: u32 },
    /// Replaces the entire host part, including non-text fields such as tool state.
    ReplacePart {
        mid: String,
        part: u32,
        value: Value,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InsertPosition {
    Before,
    After,
}

/// The newest acknowledged message of a session. `seq` is 0 and the identity fields
/// are empty before anything has been ingested.
#[cfg(any(test, feature = "test-seams"))]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Cursor {
    pub seq: i64,
    pub mid: Option<String>,
    pub digest: Option<String>,
}

/// One completed message as the plugin sent it.
#[cfg(any(test, feature = "test-seams"))]
pub struct Ingest {
    pub mid: String,
    pub digest: String,
    pub body: String,
}

#[cfg(any(test, feature = "test-seams"))]
#[derive(Debug, PartialEq, Eq)]
pub enum Ingested {
    /// The messages and the new cursor have committed.
    Advanced(Cursor),
    /// The plugin's base is not the stored cursor; nothing was written.
    Mismatch(Cursor),
}

/// The v3 journal's rows, which tests seed to prove retention still erases them.
#[cfg(any(test, feature = "test-seams"))]
pub struct Journal {
    store: Arc<SqliteStore>,
}

#[cfg(any(test, feature = "test-seams"))]
fn write_cursor(
    conn: &rusqlite::Connection,
    session: &str,
    cursor: &Cursor,
) -> rusqlite::Result<usize> {
    conn.execute(
        "INSERT INTO harness_shim_cursor(session,last_seq,last_mid,last_digest) VALUES (?1,?2,?3,?4)
         ON CONFLICT(session) DO UPDATE SET last_seq=excluded.last_seq,last_mid=excluded.last_mid,last_digest=excluded.last_digest",
        rusqlite::params![session, cursor.seq, cursor.mid, cursor.digest],
    )
}

#[cfg(any(test, feature = "test-seams"))]
fn read_cursor(conn: &rusqlite::Connection, session: &str) -> rusqlite::Result<Cursor> {
    Ok(conn
        .query_row(
            "SELECT last_seq,last_mid,last_digest FROM harness_shim_cursor WHERE session=?1",
            [session],
            |row| {
                Ok(Cursor {
                    seq: row.get(0)?,
                    mid: Some(row.get(1)?),
                    digest: Some(row.get(2)?),
                })
            },
        )
        .optional()?
        .unwrap_or_default())
}

#[cfg(any(test, feature = "test-seams"))]
impl Journal {
    pub fn open(store: Arc<SqliteStore>) -> Result<Self, Error> {
        crate::store_schema::migrate_main(&store)?;
        Ok(Self { store })
    }

    pub fn cursor(&self, session: &str) -> Result<Cursor, Error> {
        Ok(self.store.with_conn(|conn| read_cursor(conn, session))?)
    }

    /// Every stored message of a session in arrival order, as `(mid, body)`.
    pub fn history(&self, session: &str) -> Result<Vec<(String, String)>, Error> {
        Ok(self.store.with_conn(|conn| {
            let mut statement = conn.prepare(
                "SELECT mid,body FROM harness_shim_message WHERE session=?1 ORDER BY seq",
            )?;
            let rows = statement.query_map([session], |row| Ok((row.get(0)?, row.get(1)?)))?;
            rows.collect()
        })?)
    }

    /// Appends `messages` after `base`, or after nothing when `reset` discards the
    /// stored history first, as earlier builds did.
    pub fn ingest(
        &self,
        session: &str,
        reset: bool,
        base: (Option<&str>, Option<&str>),
        messages: &[Ingest],
    ) -> Result<Ingested, Error> {
        let committed = self.store.with_conn_fenced(|tx| {
            let mut cursor = read_cursor(tx, session)?;
            if reset {
                tx.execute("DELETE FROM harness_shim_message WHERE session=?1", [session])?;
                tx.execute("DELETE FROM harness_shim_cursor WHERE session=?1", [session])?;
                cursor = Cursor::default();
            } else if (cursor.mid.as_deref(), cursor.digest.as_deref()) != base {
                return Ok(Ingested::Mismatch(cursor));
            }
            let mut insert = tx.prepare_cached(
                "INSERT INTO harness_shim_message(session,seq,mid,digest,body) VALUES (?1,?2,?3,?4,?5)",
            )?;
            for message in messages {
                cursor.seq += 1;
                insert.execute(rusqlite::params![
                    session,
                    cursor.seq,
                    message.mid,
                    message.digest,
                    message.body
                ])?;
                cursor.mid = Some(message.mid.clone());
                cursor.digest = Some(message.digest.clone());
            }
            if !messages.is_empty() {
                write_cursor(tx, session, &cursor)?;
            }
            Ok(Ingested::Advanced(cursor))
        })?;
        Ok(committed)
    }
}

#[cfg(test)]
mod tests;
