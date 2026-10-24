//! Each entry's descriptor record, written with the entry and read by `media:
//! "descriptors"` pages instead of the entry's body, and the media index: one row per
//! byte-backed media payload of a stored message, so a `session.media_read` finds a
//! digest without decoding or hashing stored message bodies.
use super::{encode, entries::visit_media, params, OptionalExtension, Tx};
use crate::runner::media::{MediaPart, StoredPart};
use cortexkit_store::SqliteStore;
use thalamus_runner_core::media::Described;

pub(crate) const INDEX_NAMESPACE: &str = "runner_media";
pub(crate) const INDEX_VERSION: u32 = 1;

/// The media index is keyed by message id, not by how or where entries are stored. Its
/// first version also indexes every entry stored before it from that entry's descriptor
/// record, whose `base` holds each media payload's reference at its own path; an entry
/// without a record gets its rows when a read computes the record.
pub(crate) fn enable_index(db: &SqliteStore) -> Result<(), crate::Error> {
    if db
        .migrate(
            INDEX_NAMESPACE,
            &[cortexkit_store::Migration {
                version: INDEX_VERSION,
                statements: "CREATE TABLE harness_runner_media (session_ref TEXT NOT NULL, lineage TEXT NOT NULL, sha256 TEXT NOT NULL, mid TEXT NOT NULL, path TEXT NOT NULL, mime TEXT NOT NULL, size INTEGER NOT NULL, PRIMARY KEY(session_ref,lineage,sha256,mid,path)) WITHOUT ROWID;
                INSERT OR IGNORE INTO harness_runner_media
                    SELECT m.session_ref, m.lineage, json_extract(j.value,'$.sha256'), e.mid, j.fullkey,
                           json_extract(j.value,'$.mime'), json_extract(j.value,'$.byte_size')
                    FROM harness_runner_entry_media m
                    JOIN harness_runner_entry e
                      ON e.session_ref = m.session_ref AND e.lineage = m.lineage AND e.ordinal = m.ordinal,
                    json_tree(m.base) j
                    WHERE j.key = 'url' AND j.type = 'object' AND json_extract(j.value,'$.type') = 'media_ref';",
            }],
        )?
        .store_ahead()
    {
        return Err("runner media index schema ahead".into());
    }
    Ok(())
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
    /// Index the media payloads of the message `mid` in `lineage`. Rows already there
    /// are kept: entries are immutable, so they were computed from the same bytes.
    pub(crate) fn put_media_index(
        &self,
        lineage: &str,
        mid: &str,
        media: &[MediaPart],
    ) -> rusqlite::Result<()> {
        for part in media {
            self.tx.execute(
                "INSERT OR IGNORE INTO harness_runner_media VALUES (?1,?2,?3,?4,?5,?6,?7)",
                params![
                    self.session_ref,
                    lineage,
                    part.sha256,
                    mid,
                    part.path,
                    part.mime,
                    part.size
                ],
            )?;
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
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()
    }

    /// Store `ordinal`'s descriptor record. A record already there is kept: entries are
    /// immutable, so it was computed from the same bytes.
    pub(crate) fn put_entry_media(
        &self,
        lineage: &str,
        ordinal: u64,
        described: &Described,
        parts: &[StoredPart],
    ) -> rusqlite::Result<()> {
        let base = encode(&described.base)?;
        let optional = encode(&described.optional)?;
        let parts = encode(&parts)?;
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_entry_media
                (session_ref,lineage,ordinal,digest,parts,optional,base_bytes,base)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                self.session_ref,
                lineage,
                ordinal,
                described.digest,
                parts,
                optional,
                base.len(),
                base
            ],
        )?;
        Ok(())
    }

    /// `ordinal`'s envelope members and descriptor record, or `None` when the entry has
    /// no descriptor record (an entry stored before records existed).
    pub(crate) fn described_entry(
        &self,
        lineage: &str,
        ordinal: u64,
    ) -> rusqlite::Result<Option<DescribedEntry>> {
        self.tx
            .query_row(
                "SELECT e.ordinal, e.written_at, e.run_id, e.delivered_as,
                        m.digest, m.parts, m.optional, m.base
                 FROM harness_runner_entry e JOIN harness_runner_entry_media m
                   ON m.session_ref=e.session_ref AND m.lineage=e.lineage AND m.ordinal=e.ordinal
                 WHERE e.session_ref=?1 AND e.lineage=?2 AND e.ordinal=?3",
                params![self.session_ref, lineage, ordinal],
                |row| {
                    let parts: String = row.get(5)?;
                    let optional: String = row.get(6)?;
                    let base: String = row.get(7)?;
                    visit_media(parts.len() + optional.len() + base.len());
                    let digest: String = row.get(4)?;
                    Ok(DescribedEntry {
                        ordinal: row.get(0)?,
                        written_at: row.get(1)?,
                        run_id: row.get(2)?,
                        delivered_as: row.get(3)?,
                        parts: serde_json::from_str(&parts).map_err(|e| corrupt(5, e))?,
                        described: Described {
                            digest: digest.clone(),
                            part_digests: Vec::new(),
                            base: serde_json::from_str(&base).map_err(|e| corrupt(7, e))?,
                            optional: serde_json::from_str(&optional).map_err(|e| corrupt(6, e))?,
                        },
                        digest,
                    })
                },
            )
            .optional()
    }
}
