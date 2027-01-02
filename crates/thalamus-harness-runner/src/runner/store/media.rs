//! Each entry's descriptor record, written with the entry and read with the entry's
//! body by `media: "descriptors"` pages, and the media index: one row per
//! byte-backed media payload of a stored message, so a `session.media_read` finds a
//! digest without decoding or hashing stored message bodies.
use super::{encode, entries::visit_media, params, OptionalExtension, Tx};
use crate::runner::descriptor::{Described, Payload, Reference};
use crate::runner::media::{MediaPart, StoredPart};
use crate::sqlite_integer::{read_u64, sql_i64};
use cortexkit_store::SqliteStore;

/// Convert descriptor records written while records kept a described copy of each
/// message (`harness_runner_entry_media_legacy`): every reference that copy carried
/// becomes a stored reference at its own pointer, and the old fallback references are
/// kept, so each record describes its message exactly as before. Runs at start-up in
/// bounded batches and drops the old table once it is empty.
pub(crate) fn convert_legacy(db: &SqliteStore) -> Result<(), crate::Error> {
    let present: bool = db.with_conn(|c| {
        c.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='harness_runner_entry_media_legacy')",
            [],
            |r| r.get(0),
        )
    })?;
    if !present {
        return Ok(());
    }
    let mut converted = 0usize;
    loop {
        let done = db.with_conn_fenced(|tx| {
            let rows = tx
                .prepare("SELECT session_ref, lineage, ordinal, digest, parts, optional, base FROM harness_runner_entry_media_legacy LIMIT 256")?
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        read_u64(r, 2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, String>(5)?,
                        r.get::<_, String>(6)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if rows.is_empty() {
                tx.execute_batch("DROP TABLE harness_runner_entry_media_legacy")?;
                return Ok(true);
            }
            for (session_ref, lineage, ordinal, digest, parts, optional, base) in rows {
                let base: serde_json::Value =
                    serde_json::from_str(&base).map_err(|e| corrupt(6, e))?;
                let optional: Vec<Payload> =
                    serde_json::from_str(&optional).map_err(|e| corrupt(5, e))?;
                let mut stored = Vec::new();
                references(&base, String::new(), &mut stored);
                stored.extend(optional);
                let stored = Described {
                    digest: digest.clone(),
                    part_digests: Vec::new(),
                    base: serde_json::Value::Null,
                    optional: Vec::new(),
                    forced: stored,
                }
                .stored();
                tx.execute(
                    "INSERT OR IGNORE INTO harness_runner_entry_media(session_ref,lineage,ordinal,digest,parts,payloads) VALUES (?1,?2,?3,?4,?5,?6)",
                    params![session_ref, lineage, sql_i64(ordinal)?, digest, parts, encode(&stored)?],
                )?;
                tx.execute(
                    "DELETE FROM harness_runner_entry_media_legacy WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
                    params![session_ref, lineage, sql_i64(ordinal)?],
                )?;
                converted += 1;
            }
            Ok(false)
        })?;
        if done {
            tracing::info!(target: "runner", converted, "descriptor records converted to stored references");
            return Ok(());
        }
    }
}

/// Every payload reference in a described message, with the pointer it sits at.
fn references(value: &serde_json::Value, at: String, out: &mut Vec<Payload>) {
    match value {
        serde_json::Value::Object(map) => {
            let kind = map.get("type").and_then(serde_json::Value::as_str);
            if matches!(
                kind,
                Some("media_ref" | "text_ref" | "args_ref" | "reasoning_ref")
            ) {
                if let Ok(reference) = serde_json::from_value::<Reference>(value.clone()) {
                    out.push(Payload {
                        pointer: at,
                        required: kind == Some("media_ref"),
                        reference,
                    });
                    return;
                }
            }
            for (key, inner) in map {
                references(inner, crate::runner::descriptor::pointer(&at, key), out);
            }
        }
        serde_json::Value::Array(items) => {
            for (index, inner) in items.iter().enumerate() {
                references(inner, format!("{at}/{index}"), out);
            }
        }
        _ => {}
    }
}

/// What a descriptors read loads for one entry: the envelope members it needs from the
/// entry row (never its body) and the entry's descriptor record.
#[derive(Debug)]
pub(crate) struct DescribedEntry {
    pub ordinal: u64,
    pub written_at: u64,
    pub run_id: Option<String>,
    pub delivered_as: Option<String>,
    pub digest: String,
    pub parts: Vec<StoredPart>,
    pub described: Described,
}

fn corrupt(column: usize, error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(column, rusqlite::types::Type::Text, Box::new(error))
}

impl Tx<'_> {
    pub(crate) fn imported_media(
        &self,
        lineage: &str,
        digest: &str,
    ) -> rusqlite::Result<Option<(String, u64)>> {
        self.tx
            .query_row(
                "SELECT m.mime,m.size FROM harness_runner_imported_media m
             WHERE m.session_ref=?1 AND m.sha256=?3 AND EXISTS (
                 SELECT 1 FROM json_each(m.mids) id JOIN harness_runner_entry e ON e.mid=id.value
                  WHERE e.session_ref=m.session_ref AND e.lineage=?2)",
                params![self.session_ref, lineage, digest],
                |row| Ok((row.get(0)?, read_u64(row, 1)?)),
            )
            .optional()
    }

    pub(crate) fn imported_media_range(
        &self,
        digest: &str,
        start: u64,
        length: u64,
    ) -> rusqlite::Result<Vec<u8>> {
        self.tx.query_row(
            "SELECT substr(content,?3,?4) FROM harness_runner_imported_media WHERE session_ref=?1 AND sha256=?2",
            params![self.session_ref,digest,sql_i64(start.saturating_add(1))?,sql_i64(length)?],
            |row| row.get(0),
        )
    }

    /// Index the media payloads of the message `mid` in `lineage`. Rows already there
    /// are kept: entries are immutable, so they were computed from the same bytes.
    pub(crate) fn put_media_index(
        &self,
        lineage: &str,
        mid: &str,
        media: &[MediaPart],
    ) -> rusqlite::Result<()> {
        for part in media {
            self.tx
                .prepare_cached(
                    "INSERT OR IGNORE INTO harness_runner_media VALUES (?1,?2,?3,?4,?5,?6,?7)",
                )?
                .execute(params![
                    self.session_ref,
                    lineage,
                    part.sha256,
                    mid,
                    part.path,
                    part.mime,
                    sql_i64(part.size)?
                ])?;
        }
        Ok(())
    }

    /// A stored message of `lineage` holding media with digest `sha256`: its message id,
    /// the payload's path in it, and the payload's type and decoded size.
    pub(crate) fn indexed_media(
        &self,
        lineage: &str,
        sha256: &str,
    ) -> rusqlite::Result<Option<(String, String, String, u64)>> {
        self.tx
            .query_row(
                "SELECT mid, path, mime, size FROM harness_runner_media
                 WHERE session_ref=?1 AND lineage=?2 AND sha256=?3 LIMIT 1",
                params![self.session_ref, lineage, sha256],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, read_u64(r, 3)?)),
            )
            .optional()
    }

    /// Store `ordinal`'s descriptor record: the digests and the payload references
    /// computed at intake, never a described copy of the message. A record already
    /// there is kept: entries are immutable, so it was computed from the same bytes.
    pub(crate) fn put_entry_media(
        &self,
        lineage: &str,
        ordinal: u64,
        described: &Described,
        parts: &[StoredPart],
    ) -> rusqlite::Result<()> {
        let payloads = encode(&described.stored())?;
        let parts = encode(&parts)?;
        self.tx
            .prepare_cached(
                "INSERT OR IGNORE INTO harness_runner_entry_media
                (session_ref,lineage,ordinal,digest,parts,payloads)
             VALUES (?1,?2,?3,?4,?5,?6)",
            )?
            .execute(params![
                self.session_ref,
                lineage,
                sql_i64(ordinal)?,
                described.digest,
                parts,
                payloads
            ])?;
        Ok(())
    }

    /// `ordinal`'s envelope members and descriptor record, or `None` when the entry has
    /// no record (an entry stored before records existed). With `rebuild`, the described
    /// message is rebuilt from the message and the stored references; without it only the
    /// digests and part kinds are loaded and `described.base` is null. A rebuild uses
    /// `body`, the entry already read with its body; a read passes it, so that a body the
    /// harness holds is never read back inside this transaction. Without it the entry is
    /// read here.
    pub(crate) fn described_entry(
        &self,
        codec: &dyn super::entry_codec::EntryCodec,
        lineage: &str,
        ordinal: u64,
        rebuild: bool,
        body: Option<&super::entries::Entry>,
    ) -> rusqlite::Result<Option<DescribedEntry>> {
        let record = self
            .tx
            .query_row(
                "SELECT digest, parts, payloads FROM harness_runner_entry_media
                 WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
                params![self.session_ref, lineage, sql_i64(ordinal)?],
                |row| {
                    let digest: String = row.get(0)?;
                    let parts: String = row.get(1)?;
                    let payloads: String = row.get(2)?;
                    visit_media(parts.len() + payloads.len());
                    Ok((digest, parts, payloads))
                },
            )
            .optional()?;
        let Some((digest, parts, payloads)) = record else {
            return Ok(None);
        };
        // A model reply stored before replies were served cleaned keeps the descriptor
        // record of its uncleaned form until its session's reseal pass moves it
        // (`Tx::reseal_replies`). Every read serves the cleaned body, so until then its
        // description is computed here from that body, never taken from the record.
        let unmoved = self.replies()?.is_cleaned()
            && !self.replies_resealed()?
            && self
                .tx
                .query_row(
                    "SELECT role FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
                    params![self.session_ref, lineage, sql_i64(ordinal)?],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
                .is_some_and(|role| role == "assistant");
        let rebuild = rebuild || unmoved;
        if !rebuild {
            let envelope = self.tx.query_row(
                "SELECT written_at, run_id, delivered_as FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
                params![self.session_ref, lineage, sql_i64(ordinal)?],
                |r| Ok((read_u64(r, 0)?, r.get::<_, Option<String>>(1)?, r.get::<_, Option<String>>(2)?)),
            ).optional()?;
            let Some((written_at, run_id, delivered_as)) = envelope else {
                return Ok(None);
            };
            return Ok(Some(DescribedEntry {
                ordinal,
                written_at,
                run_id,
                delivered_as,
                parts: serde_json::from_str(&parts).map_err(|e| corrupt(4, e))?,
                described: Described {
                    digest: digest.clone(),
                    part_digests: Vec::new(),
                    base: serde_json::Value::Null,
                    optional: Vec::new(),
                    forced: Vec::new(),
                },
                digest,
            }));
        }
        let read;
        let entry = match body.filter(|entry| entry.ordinal == ordinal && !entry.raw.is_empty()) {
            Some(entry) => entry,
            None => {
                let Some(entry) = self.entry_at(lineage, ordinal)? else {
                    return Ok(None);
                };
                read = entry;
                &read
            }
        };
        let message: serde_json::Value =
            serde_json::from_str(&entry.raw).map_err(|e| corrupt(0, e))?;
        // The body read back is the cleaned one; an entry still on its uncleaned digest
        // hasn't been moved, so describe the body served now.
        if unmoved && !super::harness_content::is_digest_of(&message, &entry.entry_digest) {
            let (described, parts, _media) =
                codec
                    .describe(&message, entry.tag_rendered)
                    .map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            5,
                            rusqlite::types::Type::Text,
                            error.into(),
                        )
                    })?;
            return Ok(Some(DescribedEntry {
                ordinal: entry.ordinal,
                written_at: entry.written_at,
                run_id: entry.run_id.clone(),
                delivered_as: entry.delivered_as.clone(),
                digest: described.digest.clone(),
                parts,
                described,
            }));
        }
        let exposed = codec.exposed(&message, entry.tag_rendered);
        let described = Described::rebuild(
            digest.clone(),
            &exposed,
            serde_json::from_str(&payloads).map_err(|e| corrupt(5, e))?,
        )
        .map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(5, rusqlite::types::Type::Text, error.into())
        })?;
        Ok(Some(DescribedEntry {
            ordinal: entry.ordinal,
            written_at: entry.written_at,
            run_id: entry.run_id.clone(),
            delivered_as: entry.delivered_as.clone(),
            parts: serde_json::from_str(&parts).map_err(|e| corrupt(4, e))?,
            described,
            digest,
        }))
    }

    /// What the descriptor record of the entry at `ordinal` names, as it is stored
    /// ([`Described::stored`]), without reading the message. `None` when the record can't say it:
    /// there is none, or it can still be of the reply before it was cleaned
    /// ([`Self::described_entry`]).
    pub(crate) fn recorded_media(
        &self,
        lineage: &str,
        ordinal: u64,
    ) -> rusqlite::Result<Option<Vec<Payload>>> {
        if self.replies()?.is_cleaned() && !self.replies_resealed()? {
            return Ok(None);
        }
        let payloads: Option<String> = self
            .tx
            .prepare_cached(
                "SELECT payloads FROM harness_runner_entry_media
                 WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
            )?
            .query_row(
                params![self.session_ref, lineage, sql_i64(ordinal)?],
                |row| row.get(0),
            )
            .optional()?;
        let Some(payloads) = payloads else {
            return Ok(None);
        };
        serde_json::from_str(&payloads)
            .map(Some)
            .map_err(|e| corrupt(0, e))
    }

    /// Whether the entry at `ordinal` has a descriptor record, without loading it.
    pub(crate) fn has_entry_description(
        &self,
        lineage: &str,
        ordinal: u64,
    ) -> rusqlite::Result<bool> {
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_entry_media
             WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3)",
            params![self.session_ref, lineage, sql_i64(ordinal)?],
            |row| row.get(0),
        )
    }
}

#[cfg(test)]
mod tests {
    use crate::StoreAssembly;
    use serde_json::json;

    /// Replies stored before a chat began to clean its replies keep the descriptor record of
    /// their uncleaned form until the reseal pass moves them. What such a record names isn't
    /// taken for the media of the reply that a page shows.
    #[test]
    fn a_record_from_before_the_replies_were_cleaned_names_no_media() {
        let dir = tempfile::tempdir().unwrap();
        let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
        let store = super::super::Store::open(db).unwrap();
        for (reference, cleaned) in [("cleaned", true), ("as-written", false)] {
            store
                .write(reference, |tx| {
                    tx.put_session(&json!({"lineage": "lin", "render_tags": cleaned}), 1)?;
                    tx.tx.execute(
                        "INSERT INTO harness_runner_entry_media
                            (session_ref, lineage, ordinal, digest, parts, payloads)
                         VALUES (?1, 'lin', 3, 'digest', '[]', '[]')",
                        [reference],
                    )?;
                    tx.unmark_replies_resealed()
                })
                .unwrap();
        }
        let named = |reference: &str| {
            store
                .read(reference, |tx| {
                    Ok((
                        tx.replies()?.is_cleaned(),
                        tx.recorded_media("lin", 3)?.is_some(),
                    ))
                })
                .unwrap()
        };
        assert_eq!(named("cleaned"), (true, false));
        assert_eq!(named("as-written"), (false, true));
        store
            .write("cleaned", |tx| tx.mark_replies_resealed())
            .unwrap();
        assert_eq!(named("cleaned"), (true, true), "the pass moved its replies");
    }
}
