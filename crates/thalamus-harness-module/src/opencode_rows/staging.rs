use std::{
    fs::{self, File},
    io::{BufReader, Read},
    path::{Path, PathBuf},
};

use rusqlite::{params, Connection};
use sha2::{Digest, Sha256};

use super::{
    codec::{read_frame, MAGIC},
    fail, scan, Cut, Engine, Record, Result, Segment,
};

#[derive(Debug)]
pub struct Staged {
    pub path: PathBuf,
    pub cut: Cut,
    pub end_offset: u64,
}

impl Staged {
    /// A previously verified fold can be reopened after restarting the module.
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let (cut, end): (String, u64) =
            conn.query_row("SELECT cut,end_offset FROM stage_cut", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?;
        Ok(Self {
            path: path.to_owned(),
            cut: serde_json::from_str(&cut)?,
            end_offset: end,
        })
    }

    /// Visits one folded row at a time; JSON text inside a row is never parsed.
    pub fn visit(&self, mut visit: impl FnMut(Record) -> Result<()>) -> Result<()> {
        let conn =
            Connection::open_with_flags(&self.path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let mut stmt = conn
            .prepare("SELECT table_name,row_key,hash,row FROM fold ORDER BY table_name,row_key")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let bytes: Vec<u8> = row.get(3)?;
            visit(Record::Row {
                table: row.get(0)?,
                key: row.get(1)?,
                hash: row.get(2)?,
                row: serde_json::from_slice(&bytes)?,
            })?;
        }
        Ok(())
    }
}

impl Engine {
    /// Record a verified received cut only after the caller confirms it. This
    /// updates the module's hash index, not OpenCode rows, and is not activation.
    pub fn commit_staged(&self, staged: &Staged) -> Result<()> {
        let durable = Staged::open(&staged.path)?;
        scan::Snapshot::open(&self.config)?.compatible(&durable.cut.format)?;
        let staged = &durable;
        let source =
            Connection::open_with_flags(&staged.path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        // The store records the cut first and the cache its hashes second, so
        // the cache is never ahead of the store. A retry after a crash between
        // them finds the cut already recorded and writes only the hashes.
        self.connection(|conn| {
            let tx = conn.unchecked_transaction()?;
            if let Some(previous) = super::index(&tx, &staged.cut.reference)? {
                // The same preparation, already recorded: its cut id is a fresh
                // UUID minted for that one preparation, and the length and format
                // must agree too. Any other fold naming a recorded cut falls
                // through to the base check below and is refused as stale.
                if previous.cut_id == staged.cut.cut_id
                    && previous.end_offset == staged.end_offset
                    && previous.format == staged.cut.format
                {
                    return Ok(());
                }
                if staged.cut.base_cut.as_deref() != Some(&previous.cut_id)
                    || staged.cut.start_offset != previous.end_offset
                {
                    return fail("stale_preparation");
                }
            }
            tx.execute(
                "INSERT OR REPLACE INTO oc_rows_cut VALUES (?1,?2,?3,?4)",
                params![
                    staged.cut.reference,
                    staged.cut.cut_id,
                    i64::try_from(staged.end_offset)?,
                    staged.cut.format
                ],
            )?;
            tx.commit()?;
            Ok(())
        })?;
        super::scan_file::crash_point("staged_store_committed")?;
        self.connection(|conn| {
            if super::scan_file::tag(conn, &staged.cut.reference)?.as_deref()
                == Some(staged.cut.cut_id.as_str())
            {
                return Ok(());
            }
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                "DELETE FROM scan.oc_rows_hash WHERE ref=?1",
                [&staged.cut.reference],
            )?;
            {
                let mut query = source.prepare("SELECT table_name,row_key,hash FROM fold")?;
                let mut rows = query.query([])?;
                let mut insert =
                    tx.prepare("INSERT INTO scan.oc_rows_hash VALUES (?1,?2,?3,?4)")?;
                while let Some(row) = rows.next()? {
                    insert.execute(params![
                        staged.cut.reference,
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?
                    ])?;
                }
            }
            super::scan_file::set_tag(&tx, &staged.cut.reference, &staged.cut.cut_id)?;
            tx.commit()?;
            Ok(())
        })
    }

    /// Replay a full first segment, or extend a verified previous fold. Work is
    /// copy-on-write: a damaged/truncated segment cannot alter the previous fold.
    /// The module store's committed cut is not changed by staging.
    pub fn stage(&self, segment: &Segment, previous: Option<&Staged>) -> Result<Staged> {
        let file = segment.reader()?;
        if file.metadata()?.len() != segment.length {
            return fail("segment length mismatch");
        }
        let mut reader = DigestReader {
            inner: BufReader::new(file),
            hash: Sha256::new(),
        };
        let mut magic = [0; 8];
        reader.read_exact(&mut magic)?;
        if &magic != MAGIC {
            return fail("unsupported framing version");
        }
        let mut remaining = segment.length.checked_sub(8).ok_or("short segment")?;
        let cut: Cut = read_frame(&mut reader, &mut remaining)?.ok_or("missing cut header")?;
        scan::Snapshot::open(&self.config)?.compatible(&cut.format)?;
        match previous {
            Some(previous)
                if cut.reference == previous.cut.reference
                    && cut.base_cut.as_deref() == Some(&previous.cut.cut_id)
                    && cut.start_offset == previous.end_offset => {}
            None if cut.base_cut.is_none() && cut.start_offset == 0 => {}
            _ => return fail("staging base cut mismatch"),
        }
        let path = self
            .staging_directory
            .join(format!("opencode-stage-{}.db", uuid::Uuid::new_v4()));
        let mut cleanup = Cleanup(Some(path.clone()));
        if let Some(previous) = previous {
            fs::copy(&previous.path, &path)?;
        }
        let mut conn = Connection::open(&path)?;
        conn.execute_batch("PRAGMA cache_size=-2048; PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS fold(table_name TEXT NOT NULL,row_key TEXT NOT NULL,hash TEXT NOT NULL,row BLOB NOT NULL,PRIMARY KEY(table_name,row_key)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS stage_cut(cut TEXT NOT NULL,end_offset INTEGER NOT NULL);")?;
        let tx = conn.transaction()?;
        {
            let mut upsert = tx.prepare("INSERT OR REPLACE INTO fold VALUES (?1,?2,?3,?4)")?;
            let mut delete = tx.prepare("DELETE FROM fold WHERE table_name=?1 AND row_key=?2")?;
            while let Some(record) = read_frame::<Record>(&mut reader, &mut remaining)? {
                match record {
                    Record::Row {
                        table,
                        key,
                        hash,
                        row,
                    } => {
                        if scan::key(&table, &row)? != key || super::row_hash(&row) != hash {
                            return fail("row key/hash mismatch");
                        }
                        upsert.execute(params![table, key, hash, serde_json::to_vec(&row)?])?;
                    }
                    Record::Deleted {
                        table,
                        key,
                        deleted,
                    } => {
                        if !deleted || !scan::TABLES.contains(&table.as_str()) {
                            return fail("invalid tombstone");
                        }
                        delete.execute(params![table, key])?;
                    }
                }
            }
        }
        if format!("{:x}", reader.hash.finalize()) != segment.sha256 {
            return fail("segment SHA-256 mismatch");
        }
        let end_offset = cut
            .start_offset
            .checked_add(segment.length)
            .ok_or("offset overflow")?;
        tx.execute("DELETE FROM stage_cut", [])?;
        tx.execute(
            "INSERT INTO stage_cut VALUES (?1,?2)",
            params![serde_json::to_string(&cut)?, i64::try_from(end_offset)?],
        )?;
        tx.commit()?;
        drop(conn);
        File::open(&path)?.sync_all()?;
        File::open(&self.staging_directory)?.sync_all()?;
        cleanup.0 = None;
        Ok(Staged {
            path,
            cut,
            end_offset,
        })
    }
}

struct DigestReader<R> {
    inner: R,
    hash: Sha256,
}
impl<R: Read> Read for DigestReader<R> {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let count = self.inner.read(bytes)?;
        self.hash.update(&bytes[..count]);
        Ok(count)
    }
}

struct Cleanup(Option<PathBuf>);
impl Drop for Cleanup {
    fn drop(&mut self) {
        if let Some(path) = &self.0 {
            let _ = fs::remove_file(path);
        }
    }
}
