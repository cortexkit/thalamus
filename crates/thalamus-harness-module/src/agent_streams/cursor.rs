//! The durable cursor of each agent stream: the `runner_agent_streams` migration chain.
//!
//! One row per streamed session holds the container, the stream's durable end as Engram
//! acknowledged it, the SHA-256 state at that end, and the producer's position in the
//! harness data (OpenCode 2's `(seq, time_updated)` cursor, or a session file's offset and
//! prefix digest). A row moves forward only in the transaction that records a successful
//! admit's new end. It also lists every frame end admitted but not yet confirmed in the
//! cloud, with the hash state and producer position there: Engram can lose admitted bytes
//! its cloud copy doesn't hold yet, and the list lets the producer check Engram's end and
//! resend from it. Entries leave once Engram holds them for good: once its `cloudOffset`
//! passes them, or at once on a computer without cloud backup, where the local copy is
//! the only one.
//!
//! A second table lists the record ids an OpenCode 2 stream holds, so a removal can be
//! found by comparing them with OpenCode's own. It changes in the same transactions as the
//! row, so it always describes the stream up to the recorded end. No message body is ever
//! stored here.
//!
//! The chain has a namespace of its own, so a build without it ignores both tables and a
//! rollback stays a plain swap of binaries.
use crate::sqlite_integer::read_u64;
use crate::Error;
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

pub(crate) const NAMESPACE: &str = "runner_agent_streams";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[Migration] = &[Migration {
    version: VERSION,
    // `bytes` and `digest` are the size and SHA-256 of the record's newest payload in the
    // stream, so the producer knows the session's message bytes and whether a row changed
    // without keeping its body. `put_at` is the stream end just past the frame that first put the record; a record
    // removed by a frame still unconfirmed in the cloud keeps its row, marked with that
    // frame's end in `removed_at`, until the cloud confirms the removal, so a resend from
    // an earlier end can bring it back.
    statements: "CREATE TABLE harness_runner_agent_stream (
        session_ref TEXT PRIMARY KEY,
        container TEXT NOT NULL,
        harness TEXT NOT NULL,
        native_session TEXT NOT NULL,
        host_version TEXT NOT NULL,
        stream_end INTEGER NOT NULL,
        hash_state TEXT NOT NULL,
        position TEXT NOT NULL,
        unconfirmed TEXT NOT NULL,
        partial TEXT,
        retention TEXT,
        cloud_end INTEGER NOT NULL,
        covered INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL
    ) WITHOUT ROWID;
    CREATE TABLE harness_runner_agent_stream_id (
        session_ref TEXT NOT NULL,
        record_id TEXT NOT NULL,
        bytes INTEGER NOT NULL,
        digest TEXT NOT NULL,
        put_at INTEGER NOT NULL,
        removed_at INTEGER,
        PRIMARY KEY(session_ref, record_id)
    ) WITHOUT ROWID;",
}];

/// The producer's place in the harness data at a stream end.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Position {
    /// A session kept as database records (OpenCode 2).
    Records {
        /// The highest `seq` streamed.
        seq: i64,
        /// The highest `time_updated` streamed.
        time_updated: i64,
        /// How many records the stream holds.
        count: u64,
        /// SHA-256 of the last `session_info` payload sent, `None` before the first.
        info: Option<String>,
        /// Stream bytes since the stream's start or its last snapshot's start.
        since_snapshot: u64,
        /// Blob hashes already sent.
        #[serde(default)]
        blobs: BTreeSet<String>,
    },
    /// A session kept as a file (Pi, Claude Code).
    File {
        /// Bytes of the file the stream holds.
        offset: u64,
        /// SHA-256 running state over the file's `[0, offset)`.
        prefix: String,
        /// SHA-256 of the file's last bytes before `offset` (at most [`WINDOW`]), checked
        /// on every pass; the whole prefix is checked once per start.
        window: String,
    },
}

impl Position {
    pub(crate) fn records() -> Self {
        Position::Records {
            seq: i64::MIN,
            time_updated: i64::MIN,
            count: 0,
            info: None,
            since_snapshot: 0,
            blobs: BTreeSet::new(),
        }
    }

    pub(crate) fn file() -> Self {
        Position::File {
            offset: 0,
            prefix: super::hash::save(&super::hash::State::default()),
            window: super::hash::digest_hex(&[]),
        }
    }
}

/// How many bytes before a file stream's offset every pass checks are unchanged.
pub(crate) const WINDOW: u64 = 4096;

/// A frame end admitted but not yet confirmed in the cloud.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Unconfirmed {
    pub end: u64,
    pub hash: String,
    pub position: Position,
}

/// One stream's durable cursor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Cursor {
    pub session_ref: String,
    pub container: String,
    pub harness: String,
    pub native_session: String,
    pub host_version: String,
    /// The stream's durable end, as Engram last acknowledged it.
    pub end: u64,
    /// SHA-256 state over the stream's `[0, end)`.
    pub hash: String,
    pub position: Position,
    pub unconfirmed: Vec<Unconfirmed>,
    /// The highest end Engram reported holding for good ([`super::door::Offsets::covered`]).
    pub cloud: u64,
    /// Whether the stream's first fill has been covered, so it paces with the steady
    /// window from now on.
    pub covered: bool,
    /// The frame `end` stops inside, when an admit ended mid-frame: a frame longer than
    /// one admit spans several. `position` is where the producer stood before it.
    pub partial: Option<Partial>,
    /// A snapshot frame admitted at `[start, end)` whose checkpoint and trim aren't done.
    pub retention: Option<Retention>,
}

/// A snapshot's checkpoint and trim, in progress.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Retention {
    pub start: u64,
    pub end: u64,
    /// `session.checkpoint` accepted `[start, end)`; the trim waits for the cloud.
    pub declared: bool,
}

/// A frame only partly admitted. The rest is admitted only if the producer derives the
/// same frame again from `position`: its SHA-256 must match.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Partial {
    /// Stream offset of the frame's first byte.
    pub start: u64,
    /// The whole frame's length, header included.
    pub len: u64,
    /// SHA-256 of the whole frame, hex.
    pub sha256: String,
}

/// Record-id changes that ride with one admit.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct IdChanges {
    pub put: Vec<Put>,
    pub removed: Vec<String>,
}

/// A record a frame puts: its id, and its payload's size and SHA-256.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Put {
    pub id: String,
    pub bytes: u64,
    pub digest: String,
}

pub(crate) struct Cursors {
    store: Arc<SqliteStore>,
    // Only the producer writes the index. Within that instance, totals are loaded
    // once and moved with committed index changes, with no durable format change.
    message_totals: std::sync::Mutex<HashMap<String, u64>>,
    #[cfg(test)]
    pub(crate) digest_rows_read: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    pub(crate) byte_total_scans: std::sync::atomic::AtomicUsize,
}

const COLUMNS: &str = "session_ref, container, harness, native_session, host_version, stream_end, hash_state, position, unconfirmed, cloud_end, covered, partial, retention";

impl Cursors {
    pub(crate) fn open(store: Arc<SqliteStore>) -> Result<Self, Error> {
        if store.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
            return Err("agent stream cursor schema ahead".into());
        }
        Ok(Self {
            store,
            message_totals: Default::default(),
            #[cfg(test)]
            digest_rows_read: Default::default(),
            #[cfg(test)]
            byte_total_scans: Default::default(),
        })
    }

    pub(crate) fn load(&self, session_ref: &str) -> Result<Option<Cursor>, Error> {
        self.store
            .with_read(|conn| {
                conn.query_row(
                    &format!(
                        "SELECT {COLUMNS} FROM harness_runner_agent_stream WHERE session_ref = ?1"
                    ),
                    [session_ref],
                    row_cursor,
                )
                .optional()
            })?
            .transpose()
    }

    pub(crate) fn all(&self) -> Result<Vec<Cursor>, Error> {
        let rows: Vec<Result<Cursor, Error>> = self.store.with_read(|conn| {
            conn.prepare(&format!(
                "SELECT {COLUMNS} FROM harness_runner_agent_stream ORDER BY session_ref"
            ))?
            .query_map([], row_cursor)?
            .collect()
        })?;
        rows.into_iter().collect()
    }

    /// The record ids the stream holds, removed ones left out.
    pub(crate) fn ids(&self, session_ref: &str) -> Result<BTreeSet<String>, Error> {
        Ok(self.store.with_read(|conn| {
            conn.prepare(
                "SELECT record_id FROM harness_runner_agent_stream_id
                 WHERE session_ref = ?1 AND removed_at IS NULL",
            )?
            .query_map([session_ref], |row| row.get(0))?
            .collect()
        })?)
    }

    /// Record a new stream, before its first admit.
    pub(crate) fn create(&self, cursor: &Cursor) -> Result<(), Error> {
        self.store.with_conn_fenced(|tx| {
            tx.execute(
                &format!(
                    "INSERT INTO harness_runner_agent_stream({COLUMNS}, updated_at_ms)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)"
                ),
                params![
                    cursor.session_ref,
                    cursor.container,
                    cursor.harness,
                    cursor.native_session,
                    cursor.host_version,
                    cursor.end as i64,
                    cursor.hash,
                    encode(&cursor.position),
                    encode(&cursor.unconfirmed),
                    cursor.cloud as i64,
                    cursor.covered,
                    cursor.partial.as_ref().map(encode),
                    cursor.retention.as_ref().map(encode),
                    crate::now().0 as i64
                ],
            )?;
            Ok(())
        })?;
        Ok(())
    }

    /// Write `cursor` as it stands after an admit that Engram acknowledged at `cursor.end`,
    /// with the record-id changes of the frames that admit completed, in one transaction.
    /// Refused when the stored end isn't `from`, the end the admit started at: a cursor
    /// never moves except from the end it was read at.
    pub(crate) fn admitted(
        &self,
        from: u64,
        cursor: &Cursor,
        ids: &IdChanges,
    ) -> Result<(), Error> {
        let at = cursor.end as i64;
        let mut totals = self
            .message_totals
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let mut total = totals.get(&cursor.session_ref).copied();
        let moved = self.store.with_conn_fenced(|tx| {
            let moved = tx.execute(
                "UPDATE harness_runner_agent_stream
                 SET stream_end = ?2, hash_state = ?3, position = ?4, unconfirmed = ?5,
                     cloud_end = ?6, covered = ?7, host_version = ?8, updated_at_ms = ?9,
                     partial = ?11, retention = ?12
                 WHERE session_ref = ?1 AND stream_end = ?10",
                params![
                    cursor.session_ref,
                    at,
                    cursor.hash,
                    encode(&cursor.position),
                    encode(&cursor.unconfirmed),
                    cursor.cloud as i64,
                    cursor.covered,
                    cursor.host_version,
                    crate::now().0 as i64,
                    from as i64,
                    cursor.partial.as_ref().map(encode),
                    cursor.retention.as_ref().map(encode)
                ],
            )?;
            if moved != 1 {
                return Ok(false);
            }
            let mut previous = tx.prepare_cached(
                "SELECT bytes FROM harness_runner_agent_stream_id
                 WHERE session_ref = ?1 AND record_id = ?2 AND removed_at IS NULL",
            )?;
            let mut change_total = |id: &str, bytes: u64| -> rusqlite::Result<()> {
                if let Some(current) = total {
                    let old = previous
                        .query_row(params![cursor.session_ref, id], |row| read_u64(row, 0))
                        .optional()?
                        .unwrap_or(0);
                    total = current.checked_sub(old).and_then(|sum| sum.checked_add(bytes));
                }
                Ok(())
            };
            for put in &ids.put {
                change_total(&put.id, put.bytes)?;
                tx.execute(
                    "INSERT INTO harness_runner_agent_stream_id(session_ref, record_id, bytes, digest, put_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(session_ref, record_id)
                     DO UPDATE SET removed_at = NULL, bytes = excluded.bytes, digest = excluded.digest",
                    params![cursor.session_ref, put.id, put.bytes as i64, put.digest, at],
                )?;
            }
            for id in &ids.removed {
                change_total(id, 0)?;
                tx.execute(
                    "UPDATE harness_runner_agent_stream_id SET removed_at = ?3
                     WHERE session_ref = ?1 AND record_id = ?2 AND removed_at IS NULL",
                    params![cursor.session_ref, id, at],
                )?;
            }
            Ok(true)
        })?;
        if !moved {
            return Err(format!(
                "agent_stream_cursor_moved: {} is no longer at {from}",
                cursor.session_ref
            )
            .into());
        }
        if let Some(total) = total {
            *totals
                .get_mut(&cursor.session_ref)
                .expect("the total was cached") = total;
        } else {
            totals.remove(&cursor.session_ref);
        }
        Ok(())
    }

    /// Note how far Engram's cloud copy reaches: unconfirmed entries it passed leave, as do
    /// record ids whose removal it holds.
    pub(crate) fn confirmed(&self, cursor: &Cursor) -> Result<(), Error> {
        self.store.with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_runner_agent_stream
                 SET unconfirmed = ?2, cloud_end = ?3, covered = ?4, updated_at_ms = ?5,
                     retention = ?7
                 WHERE session_ref = ?1 AND stream_end = ?6",
                params![
                    cursor.session_ref,
                    encode(&cursor.unconfirmed),
                    cursor.cloud as i64,
                    cursor.covered,
                    crate::now().0 as i64,
                    cursor.end as i64,
                    cursor.retention.as_ref().map(encode)
                ],
            )?;
            tx.execute(
                "DELETE FROM harness_runner_agent_stream_id
                 WHERE session_ref = ?1 AND removed_at IS NOT NULL AND removed_at <= ?2",
                params![cursor.session_ref, cursor.cloud as i64],
            )?;
            Ok(())
        })?;
        Ok(())
    }

    /// Move the stream back to `cursor.end`, an earlier end Engram holds (after it lost
    /// bytes, or after our store was restored): record ids put past it are forgotten and
    /// removals past it undone, so the next pass derives those frames again.
    pub(crate) fn rewound(&self, cursor: &Cursor) -> Result<(), Error> {
        let at = cursor.end as i64;
        let mut totals = self
            .message_totals
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        self.store.with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_runner_agent_stream
                 SET stream_end = ?2, hash_state = ?3, position = ?4, unconfirmed = ?5,
                     cloud_end = ?6, covered = ?7, updated_at_ms = ?8, partial = ?9,
                     retention = ?10
                 WHERE session_ref = ?1",
                params![
                    cursor.session_ref,
                    at,
                    cursor.hash,
                    encode(&cursor.position),
                    encode(&cursor.unconfirmed),
                    cursor.cloud as i64,
                    cursor.covered,
                    crate::now().0 as i64,
                    cursor.partial.as_ref().map(encode),
                    cursor.retention.as_ref().map(encode)
                ],
            )?;
            tx.execute(
                "DELETE FROM harness_runner_agent_stream_id WHERE session_ref = ?1 AND put_at > ?2",
                params![cursor.session_ref, at],
            )?;
            tx.execute(
                "UPDATE harness_runner_agent_stream_id SET removed_at = NULL
                 WHERE session_ref = ?1 AND removed_at > ?2",
                params![cursor.session_ref, at],
            )?;
            Ok(())
        })?;
        totals.remove(&cursor.session_ref);
        Ok(())
    }

    /// Stand the stream at `cursor`, read back from Engram and verified: the record ids it
    /// holds are exactly `puts`, as of its end.
    pub(crate) fn reset(&self, cursor: &Cursor, puts: &[Put]) -> Result<(), Error> {
        let at = cursor.end as i64;
        let mut totals = self
            .message_totals
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        self.store.with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_runner_agent_stream
                 SET stream_end = ?2, hash_state = ?3, position = ?4, unconfirmed = ?5,
                     cloud_end = ?6, covered = ?7, updated_at_ms = ?8, partial = ?9,
                     retention = ?10
                 WHERE session_ref = ?1",
                params![
                    cursor.session_ref,
                    at,
                    cursor.hash,
                    encode(&cursor.position),
                    encode(&cursor.unconfirmed),
                    cursor.cloud as i64,
                    cursor.covered,
                    crate::now().0 as i64,
                    cursor.partial.as_ref().map(encode),
                    cursor.retention.as_ref().map(encode)
                ],
            )?;
            tx.execute(
                "DELETE FROM harness_runner_agent_stream_id WHERE session_ref = ?1",
                [&cursor.session_ref],
            )?;
            for put in puts {
                tx.execute(
                    "INSERT INTO harness_runner_agent_stream_id(session_ref, record_id, bytes, digest, put_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![cursor.session_ref, put.id, put.bytes as i64, put.digest, at],
                )?;
            }
            Ok(())
        })?;
        if matches!(cursor.position, Position::Records { .. }) {
            totals.insert(
                cursor.session_ref.clone(),
                puts.iter().map(|put| put.bytes).sum(),
            );
        }
        Ok(())
    }

    /// The SHA-256 of the active record versions among the IDs under review.
    pub(crate) fn digests(
        &self,
        session_ref: &str,
        ids: &[&str],
    ) -> Result<HashMap<String, String>, Error> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let marks = vec!["?"; ids.len()].join(",");
        Ok(self.store.with_read(|conn| {
            conn.prepare_cached(&format!(
                "SELECT record_id, digest FROM harness_runner_agent_stream_id
                 WHERE session_ref = ? AND removed_at IS NULL AND record_id IN ({marks})"
            ))?
            .query_map(
                rusqlite::params_from_iter(std::iter::once(session_ref).chain(ids.iter().copied())),
                |row| {
                    #[cfg(test)]
                    self.digest_rows_read
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    Ok((row.get(0)?, row.get(1)?))
                },
            )?
            .collect()
        })?)
    }

    /// The session's message bytes as the stream holds them: the newest payload size of
    /// every record it holds.
    pub(crate) fn message_bytes(&self, session_ref: &str) -> Result<u64, Error> {
        let mut totals = self
            .message_totals
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(total) = totals.get(session_ref) {
            return Ok(*total);
        }
        #[cfg(test)]
        self.byte_total_scans
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let total = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT COALESCE(SUM(bytes), 0) FROM harness_runner_agent_stream_id
                 WHERE session_ref = ?1 AND removed_at IS NULL",
                [session_ref],
                |row| row.get::<_, i64>(0),
            )
        })? as u64;
        totals.insert(session_ref.to_owned(), total);
        Ok(total)
    }
}

fn encode<T: Serialize>(value: &T) -> String {
    serde_json::to_string(value).expect("cursor fields encode")
}

fn row_cursor(row: &rusqlite::Row<'_>) -> rusqlite::Result<Result<Cursor, Error>> {
    let position: String = row.get(7)?;
    let unconfirmed: String = row.get(8)?;
    let partial: Option<String> = row.get(11)?;
    let retention: Option<String> = row.get(12)?;
    let decoded = (|| -> Result<Cursor, Error> {
        Ok(Cursor {
            session_ref: row.get(0)?,
            container: row.get(1)?,
            harness: row.get(2)?,
            native_session: row.get(3)?,
            host_version: row.get(4)?,
            end: row.get::<_, i64>(5)? as u64,
            hash: row.get(6)?,
            position: serde_json::from_str(&position)?,
            unconfirmed: serde_json::from_str(&unconfirmed)?,
            cloud: row.get::<_, i64>(9)? as u64,
            covered: row.get(10)?,
            partial: partial
                .map(|text| serde_json::from_str(&text))
                .transpose()?,
            retention: retention
                .map(|text| serde_json::from_str(&text))
                .transpose()?,
        })
    })();
    Ok(decoded)
}
