use super::{
    rows::{Cell, Table},
    *,
};
use crate::{runner::store::Tx, sqlite_integer::read_u64};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use std::collections::BTreeSet;

const TABLE: &str = "harness_runner_imported_media";

struct Media {
    mids: BTreeSet<String>,
    mime: String,
    size: i64,
    base64: String,
}

pub(super) fn collect(tx: &Transaction<'_>, snapshot: &mut Snapshot) -> Result<(), Error> {
    let lineage = snapshot.session["lineage"].as_str().unwrap_or_default();
    let reference = &snapshot.session_ref;
    let mut media = BTreeMap::new();
    if let Some(imported) = snapshot.tables.remove(TABLE) {
        for row in imported.rows {
            let [Cell::Text(digest), Cell::Text(mids), Cell::Text(mime), Cell::Integer(size), Cell::Blob { base64 }] =
                row.as_slice()
            else {
                return Err(invalid("malformed imported media"));
            };
            let mut active = BTreeSet::new();
            for mid in serde_json::from_str::<BTreeSet<String>>(mids)? {
                if tx.query_row("SELECT 1 FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND mid=?3", params![reference,lineage,mid], |_| Ok(())).optional()?.is_some() {
                    active.insert(mid);
                }
            }
            if !active.is_empty() {
                media.insert(
                    digest.clone(),
                    Media {
                        mids: active,
                        mime: mime.clone(),
                        size: *size,
                        base64: base64.clone(),
                    },
                );
            }
        }
    }

    // The host can re-encode an upload before keeping it. Preserve the original
    // digest's readable bytes, but not the source's upload IDs or delivery ledger.
    let mut query = tx.prepare(
        "SELECT u.sha256,u.upload_id,u.mime,u.size,e.mid
           FROM harness_runner_upload_digest i
           JOIN harness_runner_upload u ON u.session_ref=i.session_ref AND u.upload_id=i.upload_id
           JOIN harness_delivery d ON d.id=i.delivery_id
           JOIN harness_runner_entry e ON e.session_ref=i.session_ref AND e.lineage=?2
                          AND e.mid=json_extract(d.receipt,'$.host_metadata.message_id')
          WHERE i.session_ref=?1 AND u.committed_at IS NOT NULL AND u.gone=0
            AND NOT EXISTS(SELECT 1 FROM harness_runner_media m WHERE m.session_ref=i.session_ref
                             AND m.lineage=?2 AND m.sha256=u.sha256)
          ORDER BY u.sha256,e.mid,u.upload_id",
    )?;
    let mut rows = query.query(params![reference, lineage])?;
    while let Some(row) = rows.next()? {
        let digest: String = row.get(0)?;
        let mid: String = row.get(4)?;
        match media.entry(digest) {
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                entry.get_mut().mids.insert(mid);
            }
            std::collections::btree_map::Entry::Vacant(entry) => {
                let id: String = row.get(1)?;
                let bytes = Tx::detached(tx, reference).upload_range(&id, 0, read_u64(row, 3)?)?;
                entry.insert(Media {
                    mids: [mid].into(),
                    mime: row.get(2)?,
                    size: row.get(3)?,
                    base64: STANDARD.encode(bytes),
                });
            }
        }
    }
    if !media.is_empty() {
        let mut rows = Vec::with_capacity(media.len());
        for (sha256, media) in media {
            rows.push(vec![
                Cell::Text(sha256),
                Cell::Text(serde_json::to_string(&media.mids)?),
                Cell::Text(media.mime),
                Cell::Integer(media.size),
                Cell::Blob {
                    base64: media.base64,
                },
            ]);
        }
        snapshot.tables.insert(
            TABLE.into(),
            Table {
                columns: ["sha256", "mids", "mime", "size", "content"]
                    .map(str::to_owned)
                    .into(),
                rows,
            },
        );
    }
    Ok(())
}

pub(super) fn validate(
    snapshot: &Snapshot,
    mids: &std::collections::HashSet<(&str, &str)>,
) -> Result<(), Error> {
    if let Some(table) = snapshot.tables.get(TABLE) {
        let lineage = snapshot.session["lineage"].as_str().unwrap_or_default();
        for row in &table.rows {
            let [Cell::Text(sha), Cell::Text(media_mids), Cell::Text(_), Cell::Integer(size), Cell::Blob { base64 }] =
                row.as_slice()
            else {
                return Err(invalid("malformed imported media"));
            };
            let media_mids: BTreeSet<String> = serde_json::from_str(media_mids)?;
            if media_mids.is_empty() {
                return Err(invalid("imported media has no message"));
            }
            for mid in media_mids {
                if !mids.contains(&(lineage, mid.as_str())) {
                    return Err(validate::dangling(TABLE, mid));
                }
            }
            validate::check_blob(base64, sha, *size as u64)?;
        }
    }
    Ok(())
}
