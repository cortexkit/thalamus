//! Media records for OpenCode 2 tool-result images stored before the OpenCode 2 entry
//! codec read a `data:` URL in a file block's `uri` as media.
//!
//! A message's descriptor record and media index rows are computed once, when the runner
//! takes the message in. OpenCode 2.2.3 keeps an image a tool answered with as a file
//! block whose `uri` is the image's base64 `data:` URL. Before the codec read that URL as
//! media, it described it as text: the record holds a `text_ref` over the URL when the URL
//! is larger than one inline part, and nothing for it otherwise; the message digest and
//! part digests are the same as now. No media index row names the image. So a
//! `media: "descriptors"` read serves the URL with no `media_ref`, and `session.media_read`
//! finds no bytes for the image. This pass gives those messages the record and index rows
//! the current codec computes.
//!
//! The runner keeps no copy of an OpenCode 2 message: it reads bodies back from the
//! module's OpenCode 2 server, which runs only some time after the module starts. So the
//! pass runs from the runner's sweep, one bounded step per session at a time, and each
//! step commits what it did:
//! 1. At start, when the store's display rules are behind the rule that announces this
//!    pass ([`super::display_rules`]), every live OpenCode 2 session is put on its list
//!    ([`queue`]).
//! 2. A page at a time, OpenCode 2's own database names the session's messages whose tool
//!    results hold a `data:` URL ([`Tx::media_backfill_scanned`]), as do the bodies the
//!    runner itself holds. A session with none leaves the list with nothing read back.
//! 3. A batch at a time, those messages are read back from the server and described
//!    again; each one whose record differs is staged here, and the batch leaves the list
//!    of messages to read, in one transaction ([`Tx::stage_media_records`]).
//! 4. Once none is left to read, one transaction puts the staged records in place with
//!    their media index rows and raises the session's history version once, so a reader
//!    never sees a message's description change within one history version
//!    ([`Tx::finish_media_backfill`]). A session with nothing staged keeps its version.
//!
//! The same pass also describes again the OpenCode 2 messages whose records list fewer
//! part digests than the runner contract counts parts for them. Earlier builds listed
//! none for a synthetic, system, skill, location-switched or foreground shell row (each
//! one part), and only the files of a user row (not its skills and text), so a reader
//! checking the rows refuses those entries. Which messages may hold such a record is
//! known from the runner's own store: [`queue_part_digests`] names them at start, and
//! steps 3 and 4 then read each back and replace the record only where the stored count
//! differs from the contract's.
//!
//! Builds from before this pass don't know its tables and leave them alone; the records
//! it rewrites have the shape every build reads.
use super::*;
use crate::runner::media::MediaPart;
use crate::sqlite_integer::{read_u64, sql_i64};

pub(crate) const NAMESPACE: &str = "runner_media_backfill";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    // `scanned_through` is the OpenCode 2 `seq` the database scan has read up to, NULL
    // before its first page. The totals row records whether the pass finished and what it
    // fixed.
    statements: "CREATE TABLE harness_runner_media_backfill (session_ref TEXT PRIMARY KEY, scanned_through INTEGER, scanned INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID;
CREATE TABLE harness_runner_media_backfill_candidate (session_ref TEXT NOT NULL, mid TEXT NOT NULL, PRIMARY KEY(session_ref,mid)) WITHOUT ROWID;
CREATE TABLE harness_runner_media_backfill_staged (session_ref TEXT NOT NULL, lineage TEXT NOT NULL, ordinal INTEGER NOT NULL, mid TEXT NOT NULL, entry_digest TEXT NOT NULL, digest TEXT NOT NULL, parts TEXT NOT NULL, payloads TEXT NOT NULL, media TEXT NOT NULL, PRIMARY KEY(session_ref,lineage,ordinal)) WITHOUT ROWID;
CREATE TABLE harness_runner_media_backfill_totals (finished INTEGER NOT NULL, sessions INTEGER NOT NULL, messages INTEGER NOT NULL, media INTEGER NOT NULL, unread INTEGER NOT NULL);
INSERT INTO harness_runner_media_backfill_totals VALUES (0,0,0,0,0);",
}];

/// The text that marks a stored message holding a tool result's inline media: a file
/// block's `uri` member holding a `data:` URL, as OpenCode 2 and the runner write JSON
/// (no space after the colon). The pass reads back only messages carrying it.
pub(crate) const DATA_URI: &str = "\"uri\":\"data:";

/// The first scan page's naming of the messages whose bodies the runner itself holds
/// with a tool result's inline media. It reads through the index of held bodies, so it
/// visits the few entries the runner holds, not every entry the session ever stored.
pub(crate) const HELD_CANDIDATES: &str =
    "INSERT OR IGNORE INTO harness_runner_media_backfill_candidate(session_ref, mid)
     SELECT session_ref, mid FROM harness_runner_entry INDEXED BY harness_runner_entry_held
     WHERE session_ref=?1 AND raw IS NOT NULL AND instr(raw, ?2) > 0";

/// The entries one message has in each of the session's lines, for
/// [`Tx::media_backfill_batch`]. No index starts with a message id, so a condition on
/// the session and the id alone reads every entry the session holds, once for each
/// message of the batch. This goes through the session's lines instead, each line one
/// seek of the `(session_ref, lineage, mid)` index.
pub(crate) const CANDIDATE_ENTRIES: &str =
    "SELECT e.lineage, e.ordinal, e.entry_digest, e.tag_rendered, e.raw
     FROM harness_runner_lineage l CROSS JOIN harness_runner_entry e
     WHERE l.session_ref=?1 AND e.session_ref=l.session_ref AND e.lineage=l.lineage AND e.mid=?2
     ORDER BY e.lineage, e.ordinal";

/// The messages of every live OpenCode 2 session whose descriptor records may list fewer
/// part digests than the contract counts parts, for [`queue_part_digests`]. Only a user or
/// system row can: an assistant row's record has always listed each content item, and
/// every row the model never sees has no parts. Of those, every record describing a
/// row's text has a `text` part; earlier builds gave a user row's skills a part in the
/// same build that gave its text one. A record without one may be short: a notice
/// row's record listing nothing, or a user row's listing only its files. Some such
/// records are right (a model switch has no parts, an empty prompt none for its text);
/// the pass reads them back and leaves them as they are. A record stored with spacing
/// the `instr` test below doesn't expect is named too, which costs one needless read
/// back, never a missed record. The runner's own index of entries by role finds the
/// rows, so a session's assistant rows are never visited.
pub(crate) const PART_DIGEST_CANDIDATES: &str =
    "INSERT OR IGNORE INTO harness_runner_media_backfill_candidate(session_ref, mid)
     SELECT e.session_ref, e.mid
     FROM harness_runner_session s
     CROSS JOIN harness_runner_lineage l
     CROSS JOIN harness_runner_entry e INDEXED BY harness_runner_entry_role
     CROSS JOIN harness_runner_entry_media m
     WHERE json_extract(s.record,'$.harness')=?1 AND json_extract(s.record,'$.expired_at') IS NULL
       AND l.session_ref=s.session_ref
       AND e.session_ref=l.session_ref AND e.lineage=l.lineage AND e.role IN ('user','system')
       AND m.session_ref=e.session_ref AND m.lineage=e.lineage AND m.ordinal=e.ordinal
       AND instr(m.parts, '\"part\":\"text\"') = 0";

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner media backfill schema ahead".into());
    }
    Ok(())
}

/// Put every live OpenCode 2 session on the pass's list, inside the start's display-rules
/// transaction `tx`. A store with none has nothing to fix: the pass is recorded finished.
/// Returns how many sessions were queued.
pub(super) fn queue(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<usize> {
    let queued = tx.execute(
        "INSERT OR IGNORE INTO harness_runner_media_backfill(session_ref)
         SELECT session_ref FROM harness_runner_session
         WHERE json_extract(record,'$.harness')=?1 AND json_extract(record,'$.expired_at') IS NULL",
        [crate::opencode2::HARNESS],
    )?;
    let pending: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_media_backfill)",
        [],
        |r| r.get(0),
    )?;
    tx.execute(
        "UPDATE harness_runner_media_backfill_totals SET finished=?1",
        [!pending],
    )?;
    Ok(queued)
}

/// Name the messages whose records may list too few part digests
/// ([`PART_DIGEST_CANDIDATES`]), inside the start's display-rules transaction `tx`, and
/// put each session holding one on the pass's list. A session put on the list only for
/// these is recorded as scanned: the scan of OpenCode 2's database looks for tool-result
/// images, which an earlier start already had the pass check. A session still on the
/// list keeps where it stands. Returns how many messages were named.
pub(super) fn queue_part_digests(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<usize> {
    let named = tx.execute(PART_DIGEST_CANDIDATES, [crate::opencode2::HARNESS])?;
    let queued = tx.execute(
        "INSERT OR IGNORE INTO harness_runner_media_backfill(session_ref, scanned)
         SELECT DISTINCT session_ref, 1 FROM harness_runner_media_backfill_candidate",
        [],
    )?;
    if queued > 0 {
        tx.execute(
            "UPDATE harness_runner_media_backfill_totals SET finished=0",
            [],
        )?;
    }
    Ok(named)
}

/// What the pass did: sessions whose history version it raised, messages given a new
/// record, the media those records name, and messages it could not read back unchanged
/// (gone from the server, or changed there), which keep their record.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Fixed {
    pub sessions: u64,
    pub messages: u64,
    pub media: u64,
    pub unread: u64,
}

/// Where one session's pass stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    /// Scan OpenCode 2's database after `seq` (from the start when `None`).
    Scan { after: Option<i64> },
    /// Read back the messages the scan named.
    Read,
    /// Nothing left to read: put the staged records in place.
    Finish,
}

/// A message the scan named, as the runner stored it, to be read back and described again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Candidate {
    pub lineage: String,
    pub ordinal: u64,
    pub mid: String,
    pub entry_digest: String,
    pub tag_rendered: bool,
    /// The served body when the runner holds it, so it isn't read back.
    pub held: Option<String>,
}

/// One batch of messages to read back: every mid taken off the list with it, and the
/// stored entries those mids name (none for a mid the runner never stored).
#[derive(Debug, Default)]
pub(crate) struct Batch {
    pub mids: Vec<String>,
    pub entries: Vec<Candidate>,
}

fn encode_media(media: &[MediaPart]) -> rusqlite::Result<String> {
    encode(
        &media
            .iter()
            .map(|part| serde_json::json!([part.path, part.mime, part.size, part.sha256]))
            .collect::<Vec<_>>(),
    )
}

fn decode_media(text: &str) -> rusqlite::Result<Vec<MediaPart>> {
    let rows: Vec<(String, String, u64, String)> = serde_json::from_str(text).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(7, rusqlite::types::Type::Text, Box::new(e))
    })?;
    Ok(rows
        .into_iter()
        .map(|(path, mime, size, sha256)| MediaPart {
            path,
            mime,
            size,
            sha256,
        })
        .collect())
}

/// Whether the pass is done ([`Store::settle_media_backfill`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Settled {
    /// A live session is still on the list.
    Pending,
    /// The pass finished just now, with these counts.
    Finished(Fixed),
    /// The pass was recorded finished before.
    Done,
}

impl Store {
    /// Whether the pass is done. When no live session is left on the list, the list's
    /// rows for sessions that ended or are gone are dropped and the pass is recorded
    /// finished, in one transaction; the call that does so returns the counts, for the
    /// one line that reports them. While a live session remains this only reads.
    #[track_caller]
    pub(crate) fn settle_media_backfill(&self) -> Result<Settled, Error> {
        let _timing = super::WriterTiming::new("");
        const LIVE: &str = "SELECT session_ref FROM harness_runner_session WHERE json_extract(record,'$.expired_at') IS NULL";
        let (finished, pending): (bool, bool) = self.db.with_read(|c| {
            c.query_row(
                &format!(
                    "SELECT finished, EXISTS(SELECT 1 FROM harness_runner_media_backfill WHERE session_ref IN ({LIVE}))
                     FROM harness_runner_media_backfill_totals"
                ),
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })?;
        if finished {
            return Ok(Settled::Done);
        }
        if pending {
            return Ok(Settled::Pending);
        }
        Ok(self.db.with_conn_fenced(|tx| {
            for table in [
                "harness_runner_media_backfill",
                "harness_runner_media_backfill_candidate",
                "harness_runner_media_backfill_staged",
            ] {
                tx.execute(
                    &format!("DELETE FROM {table} WHERE session_ref NOT IN ({LIVE})"),
                    [],
                )?;
            }
            // A session queued meanwhile (none is, after start) keeps the pass open.
            let pending: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_media_backfill)",
                [],
                |r| r.get(0),
            )?;
            if pending {
                return Ok(Settled::Pending);
            }
            tx.execute("UPDATE harness_runner_media_backfill_totals SET finished=1", [])?;
            tx.query_row(
                "SELECT sessions, messages, media, unread FROM harness_runner_media_backfill_totals",
                [],
                |r| {
                    Ok(Settled::Finished(Fixed {
                        sessions: read_u64(r, 0)?,
                        messages: read_u64(r, 1)?,
                        media: read_u64(r, 2)?,
                        unread: read_u64(r, 3)?,
                    }))
                },
            )
        })?)
    }

    /// Serve `session_ref`'s messages from `reader`, as a stand-in for its harness.
    #[cfg(test)]
    pub(crate) fn install_test_reader(
        &self,
        session_ref: &str,
        reader: std::sync::Arc<dyn super::harness_content::HarnessContent>,
    ) {
        self.content.install(session_ref, reader);
    }
}

impl Tx<'_> {
    /// Where this session's pass stands, or `None` when it has nothing left to do.
    pub(crate) fn media_backfill_step(&self) -> rusqlite::Result<Option<Step>> {
        let state: Option<(Option<i64>, bool)> = self
            .tx
            .query_row(
                "SELECT scanned_through, scanned FROM harness_runner_media_backfill WHERE session_ref=?1",
                [self.session_ref],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((after, scanned)) = state else {
            return Ok(None);
        };
        if !scanned {
            return Ok(Some(Step::Scan { after }));
        }
        let unread: bool = self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_media_backfill_candidate WHERE session_ref=?1)",
            [self.session_ref],
            |r| r.get(0),
        )?;
        Ok(Some(if unread { Step::Read } else { Step::Finish }))
    }

    /// Record one page of the scan: the messages it named (`found`), the `seq` it read up
    /// to, and whether it read the session's last row. The first page also names every
    /// message whose body the runner itself holds with a tool result's inline media; a
    /// session with no database to scan (`through` `None` and `done`) is named from those
    /// alone.
    pub(crate) fn media_backfill_scanned(
        &self,
        found: &[String],
        through: Option<i64>,
        done: bool,
    ) -> rusqlite::Result<()> {
        let first: bool = self.tx.query_row(
            "SELECT scanned_through IS NULL FROM harness_runner_media_backfill WHERE session_ref=?1",
            [self.session_ref],
            |r| r.get(0),
        )?;
        if first {
            self.tx
                .execute(HELD_CANDIDATES, params![self.session_ref, DATA_URI])?;
        }
        for mid in found {
            self.tx.execute(
                "INSERT OR IGNORE INTO harness_runner_media_backfill_candidate(session_ref, mid) VALUES (?1,?2)",
                params![self.session_ref, mid],
            )?;
        }
        self.tx.execute(
            "UPDATE harness_runner_media_backfill SET scanned_through=COALESCE(?2, scanned_through), scanned=?3 WHERE session_ref=?1",
            params![self.session_ref, through, done],
        )?;
        Ok(())
    }

    /// The next `limit` messages the scan named, with the entries the runner stored for
    /// them in any of the session's lines.
    pub(crate) fn media_backfill_batch(&self, limit: usize) -> rusqlite::Result<Batch> {
        let mids: Vec<String> = self
            .tx
            .prepare(
                "SELECT mid FROM harness_runner_media_backfill_candidate WHERE session_ref=?1 ORDER BY mid LIMIT ?2",
            )?
            .query_map(params![self.session_ref, sql_i64(limit)?], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        let mut entries = Vec::new();
        let mut query = self.tx.prepare(CANDIDATE_ENTRIES)?;
        for mid in &mids {
            let rows = query.query_map(params![self.session_ref, mid], |r| {
                Ok(Candidate {
                    lineage: r.get(0)?,
                    ordinal: read_u64(r, 1)?,
                    mid: mid.clone(),
                    entry_digest: r.get(2)?,
                    tag_rendered: r.get(3)?,
                    held: r.get(4)?,
                })
            })?;
            for row in rows {
                entries.push(row?);
            }
        }
        Ok(Batch { mids, entries })
    }

    /// Describe each entry of `batch` again from its body, held or read back (`bodies`,
    /// by mid, as the harness stores them), and stage each record that differs from the
    /// stored one or whose media the index lacks, and each that lists another number of
    /// part digests than the contract counts parts for the message, when the new record
    /// lists that number. A body is described in the served form whose digest the entry
    /// was stored under, as intake described it; a message the harness no longer holds,
    /// or holds changed, keeps its record and is counted unread. The batch's mids leave
    /// the list in the same transaction. Returns how many records were staged.
    pub(crate) fn stage_media_records(
        &self,
        codec: &dyn super::entry_codec::EntryCodec,
        batch: &Batch,
        bodies: &std::collections::HashMap<String, Value>,
    ) -> rusqlite::Result<usize> {
        let cleans = self.cleans_replies()?;
        let (mut staged, mut unread) = (0usize, 0u64);
        for entry in &batch.entries {
            let served = match &entry.held {
                Some(raw) => serde_json::from_str::<Value>(raw).ok(),
                // A reply stored before a change to how replies are served is still on
                // the digest of the form served then (uncleaned, or cleaned by the earlier
                // rule) until it is moved, and its record describes that form.
                None => bodies.get(&entry.mid).and_then(|body| {
                    let profile = codec.profile();
                    let forms = [
                        super::harness_content::served_message(profile, cleans, body),
                        super::harness_content::served_cleaned_before(profile, body),
                        super::harness_content::served_message(profile, false, body),
                    ];
                    // The earlier cleaning is a form only of a session that cleans.
                    let known = if cleans { &forms[..] } else { &forms[..1] };
                    known
                        .iter()
                        .find_map(|served| {
                            served.as_ref().ok().filter(|served| {
                                super::harness_content::is_digest_of(served, &entry.entry_digest)
                            })
                        })
                        .cloned()
                }),
            };
            // A message that can't be read back unchanged, or described, keeps its record.
            let Some((served, (described, parts, media))) = served.and_then(|served| {
                let description = codec.describe(&served, entry.tag_rendered).ok()?;
                Some((served, description))
            }) else {
                unread += 1;
                continue;
            };
            let payloads = encode(&described.stored())?;
            let stored: Option<(String, String)> = self
                .tx
                .query_row(
                    "SELECT parts, payloads FROM harness_runner_entry_media WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
                    params![self.session_ref, entry.lineage, sql_i64(entry.ordinal)?],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            let mut indexed = true;
            for part in &media {
                indexed &= self.tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM harness_runner_media WHERE session_ref=?1 AND lineage=?2 AND sha256=?3 AND mid=?4 AND path=?5)",
                    params![self.session_ref, entry.lineage, part.sha256, entry.mid, part.path],
                    |r| r.get::<_, bool>(0),
                )?;
            }
            let media_unrecorded = !media.is_empty()
                && !(indexed
                    && stored.as_ref().map(|(_, payloads)| payloads.as_str())
                        == Some(payloads.as_str()));
            // A record a read computes from the body (none is stored) is computed by this
            // build, so only a stored one can be short; and it is replaced only by one
            // that lists what the contract counts.
            let miscounted = stored.as_ref().is_some_and(|(stored_parts, _)| {
                let counted = cortexkit_role_llm_runner::serializer_profile::top_level_part_count(
                    codec.profile(),
                    &served,
                );
                let listed =
                    serde_json::from_str::<Vec<Value>>(stored_parts).map(|rows| rows.len());
                matches!((counted, listed), (Ok(counted), Ok(listed))
                    if listed != counted && parts.len() == counted)
            });
            if !media_unrecorded && !miscounted {
                continue;
            }
            self.tx.execute(
                "INSERT OR REPLACE INTO harness_runner_media_backfill_staged
                    (session_ref,lineage,ordinal,mid,entry_digest,digest,parts,payloads,media)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                params![
                    self.session_ref,
                    entry.lineage,
                    sql_i64(entry.ordinal)?,
                    entry.mid,
                    entry.entry_digest,
                    described.digest,
                    encode(&parts)?,
                    payloads,
                    encode_media(&media)?
                ],
            )?;
            staged += 1;
        }
        for mid in &batch.mids {
            self.tx.execute(
                "DELETE FROM harness_runner_media_backfill_candidate WHERE session_ref=?1 AND mid=?2",
                params![self.session_ref, mid],
            )?;
        }
        self.tx.execute(
            "UPDATE harness_runner_media_backfill_totals SET unread=unread+?1",
            [sql_i64(unread)?],
        )?;
        Ok(staged)
    }

    /// Put this session's staged records in place, each only while its entry is still the
    /// message it was described from, with their media index rows; raise the session's
    /// history version once when any record changed, and tell subscribers to read again
    /// as an undo does; then take the session off the list. Returns what changed.
    pub(crate) fn finish_media_backfill(&mut self, now: u64) -> rusqlite::Result<Fixed> {
        type Row = (String, u64, String, String, String, String, String, String);
        let rows: Vec<Row> = self
            .tx
            .prepare(
                "SELECT lineage, ordinal, mid, entry_digest, digest, parts, payloads, media
                 FROM harness_runner_media_backfill_staged WHERE session_ref=?1",
            )?
            .query_map([self.session_ref], |r| {
                Ok((
                    r.get(0)?,
                    read_u64(r, 1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                    r.get(7)?,
                ))
            })?
            .collect::<rusqlite::Result<_>>()?;
        let mut fixed = Fixed::default();
        // The lowest ordinal given a new record, by line.
        let mut lowest: std::collections::BTreeMap<String, u64> = Default::default();
        for (lineage, ordinal, mid, entry_digest, digest, parts, payloads, media) in rows {
            if self.entry_identity(&lineage, ordinal)? != Some((mid.clone(), entry_digest)) {
                continue;
            }
            self.tx.execute(
                "INSERT OR REPLACE INTO harness_runner_entry_media
                    (session_ref,lineage,ordinal,digest,parts,payloads)
                 VALUES (?1,?2,?3,?4,?5,?6)",
                params![
                    self.session_ref,
                    lineage,
                    sql_i64(ordinal)?,
                    digest,
                    parts,
                    payloads
                ],
            )?;
            let media = decode_media(&media)?;
            self.put_media_index(&lineage, &mid, &media)?;
            fixed.messages += 1;
            fixed.media += media.len() as u64;
            let low = lowest.entry(lineage).or_insert(ordinal);
            *low = (*low).min(ordinal);
        }
        if fixed.messages > 0 && self.raise_history_version(now)? {
            fixed.sessions = 1;
            let lineage = self
                .session::<Value>()?
                .and_then(|record| record["lineage"].as_str().map(str::to_owned));
            // A read with `media: "descriptors"` serves the entries whose records changed
            // differently from here on: a history cursor anchored before the first of them
            // on the session's line still holds, as does every cursor when none is on it.
            self.note_history_rewrite(
                lineage
                    .as_ref()
                    .map_or(Some(1), |lineage| lowest.get(lineage).copied()),
            )?;
            if let Some(lineage) = lineage {
                self.event(serde_json::json!({"event":"lineage_changed","lineage_id":lineage}));
            }
        }
        for table in [
            "harness_runner_media_backfill",
            "harness_runner_media_backfill_candidate",
            "harness_runner_media_backfill_staged",
        ] {
            self.tx.execute(
                &format!("DELETE FROM {table} WHERE session_ref=?1"),
                [self.session_ref],
            )?;
        }
        self.tx.execute(
            "UPDATE harness_runner_media_backfill_totals SET sessions=sessions+?1, messages=messages+?2, media=media+?3",
            params![sql_i64(fixed.sessions)?, sql_i64(fixed.messages)?, sql_i64(fixed.media)?],
        )?;
        Ok(fixed)
    }
}

#[cfg(test)]
#[path = "media_backfill_tests.rs"]
mod tests;

/// The pass's lookups seek indexes; none walks the session's entries.
#[cfg(test)]
mod plans {
    /// Each step of SQLite's plan for `sql`, with its `?` parameters bound to text.
    fn plan(sql: &str) -> Vec<String> {
        let f = crate::runner::tests::fixture();
        f.store
            .with_read(|conn| {
                let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                let count = statement.parameter_count();
                let values = vec!["s"; count];
                let rows = statement.query_map(rusqlite::params_from_iter(&values), |row| {
                    row.get::<_, String>(3)
                })?;
                rows.collect()
            })
            .unwrap()
    }

    /// A batch's message is looked up in each of the session's lines through the index
    /// of entries by line and message id, not by reading every entry of the session.
    #[test]
    fn a_candidates_entries_are_sought_line_by_line_by_message_id() {
        let plan = plan(super::CANDIDATE_ENTRIES);
        assert!(
            plan.iter().any(|step| step
                == "SEARCH e USING INDEX harness_runner_entry_mid (session_ref=? AND lineage=? AND mid=?)"),
            "{plan:#?}"
        );
        assert!(
            !plan.iter().any(|step| step.starts_with("SCAN")
                || step.ends_with("USING PRIMARY KEY (session_ref=?)") && step.contains(" e ")),
            "{plan:#?}"
        );
    }

    /// The first scan page names the held bodies with inline media through the index of
    /// held entries.
    #[test]
    fn held_candidates_are_read_through_the_index_of_held_entries() {
        let plan = plan(super::HELD_CANDIDATES);
        assert!(
            plan.iter().any(|step| step.starts_with(
                "SEARCH harness_runner_entry USING INDEX harness_runner_entry_held (session_ref=?)"
            )),
            "{plan:#?}"
        );
    }

    /// The start finds the records that may be short of part digests through the index
    /// of entries by role, each record by its key, never walking a session's replies.
    #[test]
    fn short_records_are_found_through_the_index_of_entries_by_role() {
        let plan = plan(super::PART_DIGEST_CANDIDATES);
        assert!(
            plan.iter().any(|step| step.starts_with(
                "SEARCH e USING INDEX harness_runner_entry_role (session_ref=? AND lineage=? AND role=?)"
            )),
            "{plan:#?}"
        );
        assert!(
            plan.iter().any(|step| step
                == "SEARCH m USING PRIMARY KEY (session_ref=? AND lineage=? AND ordinal=?)"),
            "{plan:#?}"
        );
        assert!(
            !plan
                .iter()
                .any(|step| step.starts_with("SCAN e") || step.starts_with("SCAN m")),
            "{plan:#?}"
        );
    }
}
