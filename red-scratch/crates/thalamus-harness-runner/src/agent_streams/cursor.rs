//! The durable cursor of each agent stream.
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
//! The position in a chat's own database ([`Position::Journal`]) is kept in a table apart.
//! A build that doesn't know it refuses to read a stream row that holds one, and then
//! `agent_streams.restore` would answer for no session at all while such a build runs after
//! a rollback. So the stream row holds the empty record position in its place, which every
//! build reads.
use super::journal::Key;
use super::ContainerNaming;
use crate::sqlite_integer::read_u64;
use crate::Error;
use cortexkit_store::SqliteStore;
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

/// The producer's place in the harness data at a stream end.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Position {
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
    /// A chat kept in a database of its own ([`super::journal`]).
    Journal {
        /// The highest key streamed of each table.
        keys: BTreeMap<String, Key>,
        /// How many records the stream holds.
        count: u64,
        /// SHA-256 of the last `session_info` payload sent, `None` before the first.
        info: Option<String>,
        /// Stream bytes since the stream's start.
        since_snapshot: u64,
        /// The files sent, by name, with the SHA-256 of their bytes.
        #[serde(default)]
        files: BTreeMap<String, String>,
    },
}

impl Position {
    pub fn records() -> Self {
        Position::Records {
            seq: i64::MIN,
            time_updated: i64::MIN,
            count: 0,
            info: None,
            since_snapshot: 0,
            blobs: BTreeSet::new(),
        }
    }

    pub fn file() -> Self {
        Position::File {
            offset: 0,
            prefix: super::hash::save(&super::hash::State::default()),
            window: super::hash::digest_hex(&[]),
        }
    }

    pub fn journal() -> Self {
        Position::Journal {
            keys: BTreeMap::new(),
            count: 0,
            info: None,
            since_snapshot: 0,
            files: BTreeMap::new(),
        }
    }

    /// Whether the stream's record ids are kept beside its position.
    pub(crate) fn indexes_records(&self) -> bool {
        matches!(self, Position::Records { .. } | Position::Journal { .. })
    }

    /// The position as the stream's row holds it.
    fn in_row(&self) -> std::borrow::Cow<'_, Position> {
        match self {
            Position::Journal { .. } => std::borrow::Cow::Owned(Position::records()),
            other => std::borrow::Cow::Borrowed(other),
        }
    }
}

/// The positions of a stream that its row can't hold, as `harness_runner_journal_position`
/// stores them: where the producer stands, and where it stood at each unconfirmed end.
#[derive(Serialize, Deserialize)]
struct Apart<'a> {
    position: std::borrow::Cow<'a, Position>,
    unconfirmed: Vec<std::borrow::Cow<'a, Position>>,
}

/// A cursor's `position` and `unconfirmed` columns.
pub(crate) fn position_columns(cursor: &Cursor) -> (String, String) {
    let unconfirmed: Vec<Unconfirmed> = cursor
        .unconfirmed
        .iter()
        .map(|entry| Unconfirmed {
            position: entry.position.in_row().into_owned(),
            ..entry.clone()
        })
        .collect();
    (encode(&cursor.position.in_row()), encode(&unconfirmed))
}

/// Keep `cursor`'s positions apart from its row in table `stream`, if the row can't hold
/// them. Called in the transaction that writes the row.
pub(crate) fn put_apart(
    tx: &rusqlite::Connection,
    stream: &str,
    cursor: &Cursor,
) -> rusqlite::Result<()> {
    if !matches!(cursor.position, Position::Journal { .. }) {
        return Ok(());
    }
    let apart = Apart {
        position: std::borrow::Cow::Borrowed(&cursor.position),
        unconfirmed: cursor
            .unconfirmed
            .iter()
            .map(|entry| std::borrow::Cow::Borrowed(&entry.position))
            .collect(),
    };
    tx.execute(
        "INSERT INTO harness_runner_journal_position(stream, session_ref, stream_end, positions)
         VALUES (?1,?2,?3,?4)
         ON CONFLICT(stream, session_ref)
         DO UPDATE SET stream_end=excluded.stream_end, positions=excluded.positions",
        params![
            stream,
            cursor.session_ref,
            cursor.end as i64,
            encode(&apart)
        ],
    )?;
    Ok(())
}

/// How many bytes before a file stream's offset every pass checks are unchanged.
pub const WINDOW: u64 = 4096;

/// A frame end admitted but not yet confirmed in the cloud.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Unconfirmed {
    pub end: u64,
    pub hash: String,
    pub position: Position,
}

/// One stream's durable cursor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cursor {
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
    /// Covered end of the session-ref stream's first complete pass through the history.
    /// A cover at a full pacing window alone does not set it.
    pub first_fill_end: Option<u64>,
    /// The frame `end` stops inside, when an admit ended mid-frame: a frame longer than
    /// one admit spans several. `position` is where the producer stood before it.
    pub partial: Option<Partial>,
    /// A snapshot frame admitted at `[start, end)` whose checkpoint and trim aren't done.
    pub retention: Option<Retention>,
}

impl Cursor {
    /// The cursor at the start of `head`'s stream in `container`.
    pub(crate) fn first(
        head: &super::producer::Head,
        container: String,
        host_version: String,
    ) -> Self {
        let hash = super::hash::save(&super::hash::State::default());
        let position = head.source.initial_position();
        Self {
            session_ref: head.session_ref.clone(),
            container,
            harness: head.harness.clone(),
            native_session: head.native.clone(),
            host_version,
            end: 0,
            hash: hash.clone(),
            position: position.clone(),
            unconfirmed: vec![Unconfirmed {
                end: 0,
                hash,
                position,
            }],
            cloud: 0,
            covered: false,
            first_fill_end: None,
            partial: None,
            retention: None,
        }
    }

    pub(crate) fn forget_uncovered_fill(&mut self) {
        if self.first_fill_end.is_some_and(|end| end > self.cloud) {
            self.first_fill_end = None;
        }
    }
}

/// A snapshot's checkpoint and trim, in progress.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Retention {
    pub start: u64,
    pub end: u64,
    /// `session.checkpoint` accepted `[start, end)`; the trim waits for the cloud.
    pub declared: bool,
}

/// A frame only partly admitted. The rest is admitted only if the producer derives the
/// same frame again from `position`: its SHA-256 must match.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Partial {
    /// Stream offset of the frame's first byte.
    pub start: u64,
    /// The whole frame's length, header included.
    pub len: u64,
    /// SHA-256 of the whole frame, hex.
    pub sha256: String,
}

/// Record-id changes that ride with one admit.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IdChanges {
    pub put: Vec<Put>,
    pub removed: Vec<String>,
}

/// A record a frame puts: its id, and its payload's size and SHA-256.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Put {
    pub id: String,
    pub bytes: u64,
    pub digest: String,
}

pub struct Cursors {
    store: Arc<SqliteStore>,
    streams: &'static str,
    ids: &'static str,
    fill_end: &'static str,
    // Load totals on demand and update them with committed index changes. Activation
    // can replace a suspended stream's index, so the producer forgets its total on resume.
    message_totals: std::sync::Mutex<HashMap<String, u64>>,
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) digest_rows_read: std::sync::atomic::AtomicUsize,
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) byte_total_scans: std::sync::atomic::AtomicUsize,
}

const COLUMNS: &str = "session_ref, container, harness, native_session, host_version, stream_end, hash_state, position, unconfirmed, cloud_end, covered, partial, retention";

/// The positions kept apart from the stream row they belong to, while they are of its end.
fn apart(stream: &str) -> String {
    format!(
        "(SELECT positions FROM harness_runner_journal_position apart
          WHERE apart.stream = '{stream}' AND apart.session_ref = {stream}.session_ref
            AND apart.stream_end = {stream}.stream_end)"
    )
}

impl Cursors {
    #[cfg(any(test, feature = "test-seams"))]
    pub fn open(store: Arc<SqliteStore>) -> Result<Self, Error> {
        Self::for_naming(store, ContainerNaming::Legacy)
    }

    pub fn for_naming(store: Arc<SqliteStore>, naming: ContainerNaming) -> Result<Self, Error> {
        crate::store_schema::migrate_main(&store)?;
        let (streams, ids, fill_end) = match naming {
            ContainerNaming::Legacy => (
                "harness_runner_agent_stream",
                "harness_runner_agent_stream_id",
                "NULL",
            ),
            ContainerNaming::SessionRef => (
                "harness_runner_move_stream",
                "harness_runner_move_stream_id",
                "first_fill_end",
            ),
        };
        Ok(Self {
            store,
            streams,
            ids,
            fill_end,
            message_totals: Default::default(),
            #[cfg(any(test, feature = "test-seams"))]
            digest_rows_read: Default::default(),
            #[cfg(any(test, feature = "test-seams"))]
            byte_total_scans: Default::default(),
        })
    }

    pub fn load(&self, session_ref: &str) -> Result<Option<Cursor>, Error> {
        self.store
            .with_read(|conn| {
                conn.query_row(
                    &format!(
                        "SELECT {COLUMNS}, {}, {} FROM {} WHERE session_ref = ?1",
                        self.fill_end,
                        apart(self.streams),
                        self.streams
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
                "SELECT {COLUMNS}, {}, {} FROM {} ORDER BY session_ref",
                self.fill_end,
                apart(self.streams),
                self.streams
            ))?
            .query_map([], row_cursor)?
            .collect()
        })?;
        rows.into_iter().collect()
    }

    /// The record ids the stream holds, removed ones left out.
    pub fn ids(&self, session_ref: &str) -> Result<BTreeSet<String>, Error> {
        Ok(self.store.with_read(|conn| {
            conn.prepare(&format!(
                "SELECT record_id FROM {} WHERE session_ref = ?1 AND removed_at IS NULL",
                self.ids
            ))?
            .query_map([session_ref], |row| row.get(0))?
            .collect()
        })?)
    }

    /// Up to `limit` record ids the stream holds after `after`, in the order of their bytes.
    pub(crate) fn ids_after(
        &self,
        session_ref: &str,
        after: &str,
        limit: usize,
    ) -> Result<Vec<String>, Error> {
        Ok(self.store.with_read(|conn| {
            conn.prepare_cached(&format!(
                "SELECT record_id FROM {} WHERE session_ref = ?1 AND record_id > ?2
                 AND removed_at IS NULL ORDER BY record_id LIMIT ?3",
                self.ids
            ))?
            .query_map(params![session_ref, after, limit as i64], |row| row.get(0))?
            .collect()
        })?)
    }

    /// Record a new stream, before its first admit.
    pub fn create(&self, cursor: &Cursor) -> Result<(), Error> {
        self.store.with_conn_fenced(|tx| self.insert(tx, cursor))?;
        Ok(())
    }

    fn insert(&self, tx: &rusqlite::Connection, cursor: &Cursor) -> rusqlite::Result<()> {
        let (position, unconfirmed) = position_columns(cursor);
        put_apart(tx, self.streams, cursor)?;
        tx.execute(
            &format!(
                "INSERT INTO {}({COLUMNS}, updated_at_ms)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
                self.streams
            ),
            params![
                cursor.session_ref,
                cursor.container,
                cursor.harness,
                cursor.native_session,
                cursor.host_version,
                cursor.end as i64,
                cursor.hash,
                position,
                unconfirmed,
                cursor.cloud as i64,
                cursor.covered,
                cursor.partial.as_ref().map(encode),
                cursor.retention.as_ref().map(encode),
                crate::now().0 as i64
            ],
        )?;
        if self.fill_end != "NULL" {
            if let Some(end) = cursor.first_fill_end {
                tx.execute(
                    "UPDATE harness_runner_move_stream SET first_fill_end = ?2 WHERE session_ref = ?1",
                    params![cursor.session_ref, end as i64],
                )?;
            }
        }
        Ok(())
    }

    /// Keep the version observed while the head is frozen, even if its stream header
    /// was written under an earlier launch of the host.
    pub(crate) fn note_move_version(&self, session_ref: &str, version: &str) -> Result<(), Error> {
        self.store.with_conn_fenced(|tx| {
            if tx.execute(
                "UPDATE harness_runner_move_stream SET host_version=?2 WHERE session_ref=?1",
                params![session_ref, version],
            )? != 1
            {
                return Err(rusqlite::Error::InvalidQuery);
            }
            Ok(())
        })?;
        Ok(())
    }

    /// Write `cursor` as it stands after an admit that Engram acknowledged at `cursor.end`,
    /// with the record-id changes of the frames that admit completed, in one transaction.
    /// Refused when the stored end isn't `from`, the end the admit started at: a cursor
    /// never moves except from the end it was read at.
    pub fn admitted(&self, from: u64, cursor: &Cursor, ids: &IdChanges) -> Result<(), Error> {
        let at = cursor.end as i64;
        let mut totals = self
            .message_totals
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let mut total = totals.get(&cursor.session_ref).copied();
        let (position, unconfirmed) = position_columns(cursor);
        let moved = self.store.with_conn_fenced(|tx| {
            let moved = tx.execute(
                &format!("UPDATE {}
                 SET stream_end = ?2, hash_state = ?3, position = ?4, unconfirmed = ?5,
                     cloud_end = ?6, covered = ?7, host_version = ?8, updated_at_ms = ?9,
                     partial = ?11, retention = ?12
                 WHERE session_ref = ?1 AND stream_end = ?10", self.streams),
                params![
                    cursor.session_ref,
                    at,
                    cursor.hash,
                    position,
                    unconfirmed,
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
            put_apart(tx, self.streams, cursor)?;
            let mut previous = tx.prepare_cached(&format!(
                "SELECT bytes FROM {} WHERE session_ref = ?1 AND record_id = ?2 AND removed_at IS NULL",
                self.ids
            ))?;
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
                    &format!("INSERT INTO {}(session_ref, record_id, bytes, digest, put_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(session_ref, record_id)
                     DO UPDATE SET removed_at = NULL, bytes = excluded.bytes, digest = excluded.digest", self.ids),
                    params![cursor.session_ref, put.id, put.bytes as i64, put.digest, at],
                )?;
            }
            for id in &ids.removed {
                change_total(id, 0)?;
                tx.execute(
                    &format!("UPDATE {} SET removed_at = ?3
                     WHERE session_ref = ?1 AND record_id = ?2 AND removed_at IS NULL", self.ids),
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
        let (_, unconfirmed) = position_columns(cursor);
        self.store.with_conn_fenced(|tx| {
            let updated = tx.execute(
                &format!(
                    "UPDATE {}
                  SET unconfirmed = ?2, cloud_end = ?3, covered = ?4, updated_at_ms = ?5,
                      retention = ?7
                  WHERE session_ref = ?1 AND stream_end = ?6",
                    self.streams
                ),
                params![
                    cursor.session_ref,
                    unconfirmed,
                    cursor.cloud as i64,
                    cursor.covered,
                    crate::now().0 as i64,
                    cursor.end as i64,
                    cursor.retention.as_ref().map(encode)
                ],
            )?;
            if updated == 1 {
                put_apart(tx, self.streams, cursor)?;
            }
            tx.execute(
                &format!(
                    "DELETE FROM {}
                  WHERE session_ref = ?1 AND removed_at IS NOT NULL AND removed_at <= ?2",
                    self.ids
                ),
                params![cursor.session_ref, cursor.cloud as i64],
            )?;
            Ok(())
        })?;
        Ok(())
    }

    /// Commit readiness only at the end the producer finished deriving and covering.
    pub(crate) fn finish_first_fill(&self, cursor: &Cursor) -> Result<(), Error> {
        let updated = self.store.with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_runner_move_stream SET first_fill_end = ?2
                 WHERE session_ref = ?1 AND stream_end = ?2 AND cloud_end = ?2 AND partial IS NULL",
                params![cursor.session_ref, cursor.end as i64],
            )
        })?;
        if updated != 1 {
            return Err("the stream cursor moved before its first fill could be recorded".into());
        }
        Ok(())
    }

    fn clear_lost_fill_end(
        &self,
        tx: &rusqlite::Connection,
        cursor: &Cursor,
    ) -> rusqlite::Result<()> {
        if self.fill_end != "NULL" {
            tx.execute(
                "UPDATE harness_runner_move_stream SET first_fill_end = NULL
                 WHERE session_ref = ?1 AND first_fill_end > ?2",
                params![cursor.session_ref, cursor.cloud as i64],
            )?;
        }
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
        let (position, unconfirmed) = position_columns(cursor);
        self.store.with_conn_fenced(|tx| {
            tx.execute(
                &format!(
                    "UPDATE {}
                 SET stream_end = ?2, hash_state = ?3, position = ?4, unconfirmed = ?5,
                     cloud_end = ?6, covered = ?7, updated_at_ms = ?8, partial = ?9,
                     retention = ?10
                  WHERE session_ref = ?1",
                    self.streams
                ),
                params![
                    cursor.session_ref,
                    at,
                    cursor.hash,
                    position,
                    unconfirmed,
                    cursor.cloud as i64,
                    cursor.covered,
                    crate::now().0 as i64,
                    cursor.partial.as_ref().map(encode),
                    cursor.retention.as_ref().map(encode)
                ],
            )?;
            put_apart(tx, self.streams, cursor)?;
            tx.execute(
                &format!(
                    "DELETE FROM {} WHERE session_ref = ?1 AND put_at > ?2",
                    self.ids
                ),
                params![cursor.session_ref, at],
            )?;
            tx.execute(
                &format!(
                    "UPDATE {} SET removed_at = NULL
                  WHERE session_ref = ?1 AND removed_at > ?2",
                    self.ids
                ),
                params![cursor.session_ref, at],
            )?;
            self.clear_lost_fill_end(tx, cursor)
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
        let (position, unconfirmed) = position_columns(cursor);
        self.store.with_conn_fenced(|tx| {
            let updated = tx.execute(
                &format!(
                    "UPDATE {}
                 SET stream_end = ?2, hash_state = ?3, position = ?4, unconfirmed = ?5,
                     cloud_end = ?6, covered = ?7, updated_at_ms = ?8, partial = ?9,
                     retention = ?10
                  WHERE session_ref = ?1",
                    self.streams
                ),
                params![
                    cursor.session_ref,
                    at,
                    cursor.hash,
                    position,
                    unconfirmed,
                    cursor.cloud as i64,
                    cursor.covered,
                    crate::now().0 as i64,
                    cursor.partial.as_ref().map(encode),
                    cursor.retention.as_ref().map(encode)
                ],
            )?;
            put_apart(tx, self.streams, cursor)?;
            // A runner reset on an older build could remove the row while the
            // producer still held it in memory. Persist the verified cursor before
            // the next admit, even if there is no longer a row to update.
            if updated == 0 {
                self.insert(tx, cursor)?;
            }
            tx.execute(
                &format!("DELETE FROM {} WHERE session_ref = ?1", self.ids),
                [&cursor.session_ref],
            )?;
            for put in puts {
                tx.execute(
                    &format!(
                        "INSERT INTO {}(session_ref, record_id, bytes, digest, put_at)
                      VALUES (?1, ?2, ?3, ?4, ?5)",
                        self.ids
                    ),
                    params![cursor.session_ref, put.id, put.bytes as i64, put.digest, at],
                )?;
            }
            self.clear_lost_fill_end(tx, cursor)
        })?;
        if cursor.position.indexes_records() {
            totals.insert(
                cursor.session_ref.clone(),
                puts.iter().map(|put| put.bytes).sum(),
            );
        }
        Ok(())
    }

    /// The active record versions at the saved cursor, used to replay a recovered suffix.
    pub(crate) fn active_puts(&self, session_ref: &str) -> Result<HashMap<String, Put>, Error> {
        Ok(self.store.with_read(|conn| {
            conn.prepare_cached(&format!(
                "SELECT record_id, bytes, digest FROM {}
                 WHERE session_ref = ?1 AND removed_at IS NULL",
                self.ids
            ))?
            .query_map([session_ref], |row| {
                let id: String = row.get(0)?;
                let put = Put {
                    id: id.clone(),
                    bytes: row.get::<_, i64>(1)? as u64,
                    digest: row.get(2)?,
                };
                Ok((id, put))
            })?
            .collect()
        })?)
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
                "SELECT record_id, digest FROM {}
                 WHERE session_ref = ? AND removed_at IS NULL AND record_id IN ({marks})",
                self.ids
            ))?
            .query_map(
                rusqlite::params_from_iter(std::iter::once(session_ref).chain(ids.iter().copied())),
                |row| {
                    #[cfg(any(test, feature = "test-seams"))]
                    self.digest_rows_read
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    Ok((row.get(0)?, row.get(1)?))
                },
            )?
            .collect()
        })?)
    }

    /// Forget the cached total when a different index may have replaced it.
    pub(crate) fn forget_message_bytes(&self, session_ref: &str) {
        self.message_totals
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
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
        #[cfg(any(test, feature = "test-seams"))]
        self.byte_total_scans
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let total = self.store.with_read(|conn| {
            conn.query_row(
                &format!(
                    "SELECT COALESCE(SUM(bytes), 0) FROM {}
                 WHERE session_ref = ?1 AND removed_at IS NULL",
                    self.ids
                ),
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
    let apart: Option<String> = row.get(14)?;
    let decoded = (|| -> Result<Cursor, Error> {
        let mut cursor = Cursor {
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
            first_fill_end: row.get::<_, Option<i64>>(13)?.map(|end| end as u64),
            partial: partial
                .map(|text| serde_json::from_str(&text))
                .transpose()?,
            retention: retention
                .map(|text| serde_json::from_str(&text))
                .transpose()?,
        };
        if let Some(apart) = apart {
            let apart: Apart<'_> = serde_json::from_str(&apart)?;
            cursor.position = apart.position.into_owned();
            for (entry, position) in cursor.unconfirmed.iter_mut().zip(apart.unconfirmed) {
                entry.position = position.into_owned();
            }
        }
        Ok(cursor)
    })();
    Ok(decoded)
}
