//! The record producer: an OpenCode 2 session's rows, read from the shared server's own
//! database through the read-only opener every host database uses ([`crate::host_db`]).
//!
//! OpenCode 2.2.3's import takes public shapes, not rows: a message is `{id, type,
//! ...data}`, and `data` is the stored JSON of that shape, so a row becomes its frame
//! without an HTTP read. Each `record_put` payload is that object with `data`'s text
//! spliced in byte for byte. The session's own record (`session_info`) is the public
//! `Session.Info`, read over the API by the caller and passed in.
use super::cursor::{Cursors, IdChanges, Partial, Position, Put};
use super::frame::Kind;
use super::sources::{Out, Produced, SourceError};
use rusqlite::OptionalExtension as _;
use serde_json::{value::RawValue, Value};
use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::path::Path;

/// Rows one page reads.
const PAGE_ROWS: i64 = 256;

/// How many of the newest streamed rows every pass checks for edits. OpenCode edits a
/// finished message for its own bookkeeping within seconds of finishing it.
const RECENT_ROWS: i64 = 64;

/// How far before a comparison of all rows the next one still looks at rows, so an edit
/// committed while a later row was being streamed isn't missed for its earlier stamp.
const EDIT_SKEW_MS: i64 = 60_000;

/// Which streamed rows a pass checks for edits. Each is sent again only when its payload
/// differs from the stream's.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Edits {
    /// The newest [`RECENT_ROWS`].
    Recent,
    /// Those, and every row after this `seq`: the rows of the run that ended.
    Run { after: i64 },
    /// Every row stamped since the session was compared like this last, when the newest
    /// stamp was `since`. It walks over all the session's rows.
    All { since: i64 },
}

impl Edits {
    /// The `seq` the check begins after, and the stamp a row must be newer than.
    fn bounds(
        self,
        conn: &rusqlite::Connection,
        input: &Input<'_>,
        seq: i64,
    ) -> rusqlite::Result<(i64, i64)> {
        let recent = || {
            conn.query_row(
                "SELECT seq FROM session_message WHERE session_id = ?1 AND seq <= ?2
                 ORDER BY seq DESC LIMIT 1 OFFSET ?3",
                rusqlite::params![input.native, seq, RECENT_ROWS],
                |row| row.get(0),
            )
            .optional()
            .map(|seq| seq.unwrap_or(i64::MIN))
        };
        Ok(match self {
            Self::Recent => (recent()?, i64::MIN),
            Self::Run { after } => (recent()?.min(after), i64::MIN),
            Self::All { since } => (i64::MIN, since.saturating_sub(EDIT_SKEW_MS)),
        })
    }
}

/// What one record pass needs besides the database.
pub(crate) struct Input<'a> {
    pub database: &'a Path,
    pub native: &'a str,
    pub position: &'a Position,
    pub cursors: &'a Cursors,
    pub session_ref: &'a str,
    /// The session's message bytes as the stream holds them.
    pub message_bytes: u64,
    /// The session's public info as the server serves it now, encoded.
    pub info: &'a [u8],
    pub edits: Edits,
    /// The stream is in its first fill: `edits` waits for the pass that catches up. Each
    /// pass before it would read everything the earlier ones sent, and the last comparison
    /// finds the same edits.
    pub filling: bool,
    /// Once a pass sends this many bytes, the stream may be covered before it is caught up.
    /// Such a pass of a first fill compares too.
    pub cover_at: u64,
    pub partial: Option<&'a Partial>,
    /// Compare the session's ids with the stream's and send a removal.
    pub check_removals: bool,
    pub budget: u64,
    pub snapshot_ratio: u64,
}

struct Row {
    id: String,
    kind: String,
    seq: i64,
    time_updated: i64,
    data: String,
}

const CREDENTIAL_ID: &str = "credentialID";

fn owns_credential(kind: Option<&str>) -> bool {
    matches!(kind, Some("assistant" | "compaction"))
}

/// A transferred assistant or compaction row must replay with the destination store's
/// credential, not be bound to the source store's local placeholder. Keep all other
/// fields raw: in particular the ordering in a stored tool input goes to the model.
pub(crate) fn portable_row(raw: &str) -> serde_json::Result<Cow<'_, str>> {
    fn present<'de, D: serde::Deserializer<'de>>(
        field: D,
    ) -> Result<Option<&'de RawValue>, D::Error> {
        serde::Deserialize::deserialize(field).map(Some)
    }
    #[derive(serde::Deserialize)]
    struct Binding<'a> {
        #[serde(rename = "type")]
        kind: Option<&'a str>,
        #[serde(default, borrow, rename = "credentialID", deserialize_with = "present")]
        credential: Option<&'a RawValue>,
    }
    let binding: Binding<'_> = serde_json::from_str(raw)?;
    if binding.credential.is_none() || !owns_credential(binding.kind) {
        return Ok(Cow::Borrowed(raw));
    }
    let mut fields: std::collections::BTreeMap<String, &RawValue> = serde_json::from_str(raw)?;
    fields.remove(CREDENTIAL_ID);
    serde_json::to_string(&fields).map(Cow::Owned)
}

pub(crate) fn portable_value(mut row: Value) -> Value {
    if owns_credential(row["type"].as_str()) {
        row.as_object_mut()
            .expect("row with a type")
            .remove(CREDENTIAL_ID);
    }
    row
}

/// Count a copied session's rows and read their last sequence from the destination.
pub fn copied_rows(database: &Path, session: &str) -> Result<(u64, u64), String> {
    use crate::sqlite_integer::read_u64;
    let reader = crate::host_db::open_readonly(database).map_err(|error| error.to_string())?;
    reader
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT COUNT(*), COALESCE(MAX(seq), 0) FROM session_message WHERE session_id=?1",
                [session],
                |row| Ok((read_u64(row, 0)?, read_u64(row, 1)?)),
            )?)
        })
        .map_err(|error| error.to_string())
}

/// The frames a pass sends. A pass amid a first fill sends new messages only.
pub(crate) fn produce(input: Input<'_>) -> Result<Produced, SourceError> {
    // With no message held there is nothing to compare, and `pass` finds that out at once.
    if input.filling && matches!(input.position, Position::Records { count: 1.., .. }) {
        let mut produced = pass(&input, false)?;
        let first = produced.frames.first();
        let sent: u64 = produced
            .frames
            .iter()
            .map(|frame| (super::frame::HEADER_LEN + frame.payload.len()) as u64)
            .sum();
        match input.partial {
            // The rest of a frame that is half sent goes first, whichever pass made it.
            Some(partial)
                if first.is_some_and(|frame| {
                    let bytes = super::frame::encode(frame.kind, &frame.payload);
                    super::writer::same_frame(&bytes, partial)
                }) =>
            {
                produced.caught_up = false;
                return Ok(produced);
            }
            // A snapshot holds every message as it is now.
            None if first.is_some_and(|frame| frame.snapshot)
                || (!produced.caught_up && sent < input.cover_at) =>
            {
                return Ok(produced)
            }
            _ => {}
        }
    }
    pass(&input, true)
}

/// The frames of one pass, in order: the session info when it changed, then with
/// `check_held` each edited message, then the new finished ones (a message's blobs before
/// it), then with `check_held` any removals. When the bytes since the last snapshot exceed
/// `snapshot_ratio` times the estimated snapshot size, try to send a single
/// `record_snapshot` instead.
fn pass(input: &Input<'_>, check_held: bool) -> Result<Produced, SourceError> {
    let Position::Records {
        seq,
        count,
        info,
        since_snapshot,
        ..
    } = input.position.clone()
    else {
        return Err(SourceError::Unsupported {
            code: "agent_stream_position_kind",
            message: "a record source was given a file position".into(),
        });
    };
    let reader = crate::host_db::open_readonly(input.database)
        .map_err(|error| SourceError::Busy(error.to_string()))?;
    let busy = |error: crate::Error| SourceError::Busy(error.to_string());
    let info_digest = super::hash::digest_hex(input.info);
    // A snapshot's own size: the session's info and messages, their separators, and a
    // frame header. Measured against it, a stream just snapshotted never snapshots again
    // until it has grown by its own edits.
    let snapshot_size =
        (super::frame::HEADER_LEN + input.info.len() + 32) as u64 + input.message_bytes + count;
    if input.message_bytes > 0
        && since_snapshot > input.snapshot_ratio.saturating_mul(snapshot_size)
    {
        return snapshot(&reader, input, &info_digest);
    }
    let mut frames = Vec::new();
    let mut after = input.position.clone();
    let grow = |after: &mut Position, bytes: usize| {
        if let Position::Records { since_snapshot, .. } = after {
            *since_snapshot += (super::frame::HEADER_LEN + bytes) as u64;
        }
    };
    if info.as_deref() != Some(info_digest.as_str()) {
        if let Position::Records { info, .. } = &mut after {
            *info = Some(info_digest.clone());
        }
        grow(&mut after, input.info.len());
        frames.push(Out {
            kind: Kind::SessionInfo,
            payload: input.info.to_vec(),
            after: after.clone(),
            ids: IdChanges::default(),
            snapshot: false,
        });
    }
    let (mut look_after, since) = reader
        .read(|conn| Ok(input.edits.bounds(conn, input, seq)?))
        .map_err(busy)?;
    let mut used = 0u64;
    let mut caught_up = true;
    // First the rows the stream holds that may have been edited since, then the new ones.
    let mut checking = check_held;
    let mut through = seq;
    'pages: loop {
        let page = reader
            .read(|conn| {
                Ok(if checking {
                    rows(
                        conn,
                        "SELECT id, type, seq, time_updated, data FROM session_message
                         WHERE session_id = ?1 AND seq > ?2 AND seq <= ?3 AND time_updated > ?4
                         ORDER BY seq LIMIT ?5",
                        rusqlite::params![input.native, look_after, seq, since, PAGE_ROWS],
                    )?
                } else {
                    rows(
                        conn,
                        "SELECT id, type, seq, time_updated, data FROM session_message
                         WHERE session_id = ?1 AND seq > ?2 ORDER BY seq LIMIT ?3",
                        rusqlite::params![input.native, through, PAGE_ROWS],
                    )?
                })
            })
            .map_err(busy)?;
        let Some(last) = page.last().map(|row| row.seq) else {
            if !std::mem::take(&mut checking) {
                break;
            }
            continue;
        };
        if checking {
            look_after = last;
        }
        if used >= input.budget {
            caught_up = false;
            break 'pages;
        }
        let reviewed: Vec<_> = page.iter().map(|row| row.id.as_str()).collect();
        let streamed = input
            .cursors
            .digests(input.session_ref, &reviewed)
            .map_err(busy)?;
        for row in &page {
            if row.seq > seq && row.kind == "assistant" && !finished(&row.data) {
                // The first unfinished reply ends what a pass streams: OpenCode's import
                // drops an unsettled message, and this one is sent once it settles.
                break 'pages;
            }
            if used >= input.budget {
                caught_up = false;
                break 'pages;
            }
            if row.seq > seq {
                through = row.seq;
            }
            let payload = record(&row.id, &row.kind, &row.data);
            let digest = super::hash::digest_hex(&payload);
            let known = streamed.get(&row.id);
            if known == Some(&digest) {
                continue;
            }
            for (hash, mime, data) in blobs_of(&reader, input.native, &row.id, &after)? {
                let blob = serde_json::to_vec(&serde_json::json!({
                "hash": hash,
                "mime": mime,
                "bytes": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &data),
            }))
            .expect("a blob frame encodes");
                if let Position::Records { blobs, .. } = &mut after {
                    blobs.insert(hash);
                }
                grow(&mut after, blob.len());
                used += blob.len() as u64;
                frames.push(Out {
                    kind: Kind::Blob,
                    payload: blob,
                    after: after.clone(),
                    ids: IdChanges::default(),
                    snapshot: false,
                });
            }
            parts_refused(&reader, input.native, &row.id)?;
            if let Position::Records {
                seq,
                time_updated,
                count,
                ..
            } = &mut after
            {
                *seq = (*seq).max(row.seq);
                *time_updated = (*time_updated).max(row.time_updated);
                if known.is_none() {
                    *count += 1;
                }
            }
            grow(&mut after, payload.len());
            used += payload.len() as u64;
            frames.push(Out {
                kind: Kind::RecordPut,
                ids: IdChanges {
                    put: vec![Put {
                        id: row.id.clone(),
                        bytes: payload.len() as u64,
                        digest,
                    }],
                    removed: Vec::new(),
                },
                payload,
                after: after.clone(),
                snapshot: false,
            });
        }
    }
    if check_held && input.check_removals && caught_up {
        let current = ids(&reader, input.native).map_err(busy)?;
        let gone: Vec<String> = input
            .cursors
            .ids(input.session_ref)
            .map_err(busy)?
            .into_iter()
            .filter(|id| !current.contains(id))
            .collect();
        if !gone.is_empty() {
            let payload =
                serde_json::to_vec(&serde_json::json!({ "ids": gone })).expect("a removal encodes");
            if let Position::Records { count, .. } = &mut after {
                *count = count.saturating_sub(gone.len() as u64);
            }
            grow(&mut after, payload.len());
            frames.push(Out {
                kind: Kind::RecordRemove,
                payload,
                after: after.clone(),
                ids: IdChanges {
                    put: Vec::new(),
                    removed: gone,
                },
                snapshot: false,
            });
        }
    }
    Ok(Produced {
        frames,
        caught_up,
        ..Produced::default()
    })
}

/// The newest `seq` of each `(key, database, session)`, read through the session's
/// `seq` index: one short read per session. Sessions whose database can't be read now are
/// left out.
pub(crate) fn newest(sessions: &[(String, std::path::PathBuf, String)]) -> HashMap<String, i64> {
    let mut readers: HashMap<&Path, Option<crate::host_db::Reader>> = HashMap::new();
    let mut found = HashMap::new();
    for (key, database, native) in sessions {
        let reader = readers
            .entry(database.as_path())
            .or_insert_with(|| crate::host_db::open_readonly(database).ok());
        let Some(reader) = reader else {
            continue;
        };
        let newest: Option<i64> = reader
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT MAX(seq) FROM session_message WHERE session_id = ?1",
                    [native],
                    |row| row.get(0),
                )?)
            })
            .ok()
            .flatten();
        if let Some(newest) = newest {
            found.insert(key.clone(), newest);
        }
    }
    found
}

/// One `record_put` payload: `{"id":…,"type":…` followed by the stored `data` object's
/// members byte for byte, as OpenCode's public shape spreads them.
pub fn record(id: &str, kind: &str, data: &str) -> Vec<u8> {
    let mut payload = format!(
        "{{\"id\":{},\"type\":{}",
        serde_json::Value::from(id),
        serde_json::Value::from(kind)
    )
    .into_bytes();
    let body = data.trim_start();
    let rest = body.strip_prefix('{').unwrap_or(body).trim_start();
    if rest.starts_with('}') {
        payload.push(b'}');
    } else {
        payload.push(b',');
        payload.extend_from_slice(rest.as_bytes());
    }
    payload
}

/// Whether a stored assistant message has finished: OpenCode stamps `time.completed`.
fn finished(data: &str) -> bool {
    #[derive(serde::Deserialize)]
    struct Data {
        #[serde(default)]
        time: Time,
    }
    #[derive(serde::Deserialize, Default)]
    struct Time {
        completed: Option<serde_json::Value>,
    }
    serde_json::from_str::<Data>(data)
        .is_ok_and(|data| data.time.completed.is_some_and(|t| t.is_number()))
}

/// Index the already-streamed messages at the receiver's own sequence and edit time.
pub(crate) fn move_baseline(
    database: &std::path::Path,
    native: &str,
    info: &[u8],
    expected: u64,
    mut include: impl FnMut(&Put) -> rusqlite::Result<bool>,
) -> Result<Result<Position, &'static str>, crate::Error> {
    let reader = crate::host_db::open_readonly(database)?;
    let mut position = Position::records();
    let Position::Records {
        seq,
        time_updated,
        count,
        info: saved_info,
        ..
    } = &mut position
    else {
        unreachable!("record baseline starts at a record position")
    };
    *saved_info = Some(super::hash::digest_hex(info));
    let rows_seen = reader.read(|conn| {
        let mut stmt = conn.prepare(
            "SELECT id, type, seq, time_updated, data FROM session_message WHERE session_id=?1",
        )?;
        let mut rows = stmt.query([native])?;
        let mut rows_seen = 0;
        while let Some(row) = rows.next()? {
            let id: String = row.get(0)?;
            let kind: String = row.get(1)?;
            let data: String = row.get(4)?;
            let payload = record(&id, &kind, &data);
            *seq = (*seq).max(row.get(2)?);
            *time_updated = (*time_updated).max(row.get(3)?);
            if !include(&Put {
                id,
                bytes: payload.len() as u64,
                digest: super::hash::digest_hex(&payload),
            })? {
                return Ok(Err(
                    "the rebuilt OpenCode database has a message outside the cut",
                ));
            }
            rows_seen += 1;
        }
        Ok(Ok(rows_seen))
    })?;
    let rows_seen = match rows_seen {
        Ok(rows_seen) => rows_seen,
        Err(reason) => return Ok(Err(reason)),
    };
    if rows_seen != expected {
        return Ok(Err(
            "the rebuilt OpenCode database is missing messages from the cut",
        ));
    }
    *count = rows_seen;
    Ok(Ok(position))
}

fn rows(
    conn: &rusqlite::Connection,
    sql: &str,
    params: impl rusqlite::Params,
) -> rusqlite::Result<Vec<Row>> {
    conn.prepare(sql)?
        .query_map(params, |row| {
            Ok(Row {
                id: row.get(0)?,
                kind: row.get(1)?,
                seq: row.get(2)?,
                time_updated: row.get(3)?,
                data: row.get(4)?,
            })
        })?
        .collect()
}

/// The ids of every message the session holds.
fn ids(reader: &crate::host_db::Reader, native: &str) -> Result<BTreeSet<String>, crate::Error> {
    reader.read(|conn| {
        Ok(conn
            .prepare("SELECT id FROM session_message WHERE session_id = ?1")?
            .query_map([native], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    })
}

/// The blobs `message` refers to by reference that the stream hasn't sent yet.
fn blobs_of(
    reader: &crate::host_db::Reader,
    native: &str,
    message: &str,
    sent: &Position,
) -> Result<Vec<(String, String, Vec<u8>)>, SourceError> {
    let Position::Records { blobs, .. } = sent else {
        return Ok(Vec::new());
    };
    reader
        .read(|conn| {
            let named: Vec<String> = conn
                .prepare_cached(
                    "SELECT b.hash FROM blob_ref r JOIN blob b ON b.hash = r.hash
                     WHERE r.session_id = ?1 AND r.message_id = ?2 ORDER BY r.seq",
                )?
                .query_map([native, message], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            // SQLite reads the bytes of every row that a query with them returns, so they are
            // asked for only once it is known that the blob wasn't sent.
            let mut bytes = conn.prepare_cached("SELECT mime, data FROM blob WHERE hash = ?1")?;
            let new = named.into_iter().filter(|hash| !blobs.contains(hash));
            Ok(new
                .map(|hash| {
                    let (mime, data) =
                        bytes.query_row([&hash], |row| Ok((row.get(0)?, row.get(1)?)))?;
                    Ok((hash, mime, data))
                })
                .collect::<rusqlite::Result<_>>()?)
        })
        .map_err(|error| SourceError::Busy(error.to_string()))
}

/// A message OpenCode keeps partly in `session_part` rows has a public shape this
/// producer doesn't rebuild from its row alone; such a session stops by name rather than
/// stream a record its restore would get wrong. OpenCode 2.2.3 writes none today.
fn parts_refused(
    reader: &crate::host_db::Reader,
    native: &str,
    message: &str,
) -> Result<(), SourceError> {
    let parts: i64 = reader
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT COUNT(*) FROM session_part WHERE session_id = ?1 AND message_id = ?2",
                [native, message],
                |row| row.get(0),
            )?)
        })
        .map_err(|error| SourceError::Busy(error.to_string()))?;
    if parts > 0 {
        return Err(SourceError::Unsupported {
            code: "agent_stream_record_parts",
            message: format!("message {message} keeps {parts} parts apart"),
        });
    }
    Ok(())
}

/// A `record_snapshot` frame in OpenCode's `{info, messages}` import shape. It includes
/// messages in `seq` order up to, but not including, the first unfinished assistant row.
/// A session with media held by reference isn't snapshotted: the frames that sent its
/// blobs would be trimmed away.
fn snapshot(
    reader: &crate::host_db::Reader,
    input: &Input<'_>,
    info_digest: &str,
) -> Result<Produced, SourceError> {
    let busy = |error: crate::Error| SourceError::Busy(error.to_string());
    let referenced: i64 = reader
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT COUNT(*) FROM blob_ref WHERE session_id = ?1",
                [input.native],
                |row| row.get(0),
            )?)
        })
        .map_err(busy)?;
    if referenced > 0 {
        return Err(SourceError::Unsupported {
            code: "agent_stream_snapshot_blobs",
            message: format!("the session refers to {referenced} blobs by reference"),
        });
    }
    let all = reader
        .read(|conn| {
            Ok(rows(
                conn,
                "SELECT id, type, seq, time_updated, data FROM session_message
                 WHERE session_id = ?1 ORDER BY seq",
                [input.native],
            )?)
        })
        .map_err(busy)?;
    let mut payload = b"{\"info\":".to_vec();
    payload.extend_from_slice(input.info);
    payload.extend_from_slice(b",\"messages\":[");
    let (mut seq, mut time_updated) = (i64::MIN, i64::MIN);
    let mut put = Vec::new();
    for row in &all {
        if row.kind == "assistant" && !finished(&row.data) {
            break;
        }
        parts_refused(reader, input.native, &row.id)?;
        if !put.is_empty() {
            payload.push(b',');
        }
        let record = record(&row.id, &row.kind, &row.data);
        put.push(Put {
            id: row.id.clone(),
            bytes: record.len() as u64,
            digest: super::hash::digest_hex(&record),
        });
        payload.extend_from_slice(&record);
        seq = seq.max(row.seq);
        time_updated = time_updated.max(row.time_updated);
    }
    payload.extend_from_slice(b"]}");
    let held: BTreeSet<&String> = put.iter().map(|put| &put.id).collect();
    let removed = input
        .cursors
        .ids(input.session_ref)
        .map_err(busy)?
        .into_iter()
        .filter(|id| !held.contains(id))
        .collect();
    let after = Position::Records {
        seq,
        time_updated,
        count: put.len() as u64,
        info: Some(info_digest.to_owned()),
        since_snapshot: (super::frame::HEADER_LEN + payload.len()) as u64,
        blobs: BTreeSet::new(),
    };
    Ok(Produced {
        frames: vec![Out {
            kind: Kind::RecordSnapshot,
            payload,
            after,
            ids: IdChanges { put, removed },
            snapshot: true,
        }],
        ..Produced::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_record_spreads_the_stored_data_byte_for_byte() {
        assert_eq!(
            record("msg_1", "user", r#"{"time":{"created":1},"text":"a  b"}"#),
            br#"{"id":"msg_1","type":"user","time":{"created":1},"text":"a  b"}"#
        );
        assert_eq!(
            record("m", "assistant", "{}"),
            br#"{"id":"m","type":"assistant"}"#
        );
        assert_eq!(record("m\"", "x", " { } "), br#"{"id":"m\"","type":"x"}"#);
    }

    #[test]
    fn only_a_reply_with_a_completion_time_is_finished() {
        assert!(finished(r#"{"time":{"created":1,"completed":2}}"#));
        assert!(!finished(r#"{"time":{"created":1}}"#));
        assert!(!finished(r#"{"time":{"completed":null}}"#));
        assert!(!finished("{}"));
    }
}
