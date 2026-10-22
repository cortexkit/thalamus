//! Each entry's descriptor record, written with the entry and read by `media:
//! "descriptors"` pages instead of the entry's body.
use super::{encode, entries::visit_media, params, OptionalExtension, Tx};
use crate::runner::media::StoredPart;
use thalamus_runner_core::media::Described;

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
