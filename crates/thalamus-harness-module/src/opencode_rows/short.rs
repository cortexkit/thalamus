use super::*;
use std::sync::atomic::Ordering;

impl Engine {
    fn payload(&self, conn: &native::Reader, table: &str, key: &str) -> Result<Option<(i64, Row)>> {
        conn.read(|raw| self.payload_unchecked(raw, table, key))
    }
    fn payload_unchecked(
        &self,
        conn: &Connection,
        table: &str,
        key: &str,
    ) -> Result<Option<(i64, Row)>> {
        let _hold = self.reads.hold("payload");
        let sql = if table == "todo" {
            "SELECT rowid,* FROM todo WHERE session_id=?1 AND position=?2".to_owned()
        } else {
            format!("SELECT rowid,* FROM {table} WHERE id=?1 AND ?2 IS NOT NULL")
        };
        let (id, position) = if table == "todo" {
            serde_json::from_str::<(String, i64)>(key)?
        } else {
            (key.to_owned(), 0)
        };
        let mut statement = conn.prepare_cached(&sql)?;
        let names: Vec<_> = statement
            .column_names()
            .iter()
            .skip(1)
            .map(|s| s.to_string())
            .collect();
        let row = statement
            .query_row(params![id, position], |raw| {
                let mut row = Row::new();
                for (i, name) in names.iter().enumerate() {
                    row.insert(name.clone(), Cell::from_sql(raw.get_ref(i + 1)?));
                }
                Ok((raw.get::<_, i64>(0)?, row))
            })
            .optional()?;
        if let Some((_, row)) = &row {
            self.reads.payload_rows.fetch_add(1, Ordering::Relaxed);
            if table == "part" {
                self.reads.part_rows.fetch_add(1, Ordering::Relaxed);
            }
            let bytes = row
                .values()
                .map(|c| match c {
                    Cell::Text(s) => s.len() as u64,
                    Cell::Blob(b) | Cell::RawText(b) => b.len() as u64,
                    _ => 8,
                })
                .sum::<u64>();
            self.reads.payload_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
        Ok(row)
    }

    fn message_seen(&self, reference: &str, table: &str, key: &str, row: &Row) -> Result<()> {
        if table != "message" {
            return Ok(());
        }
        let owner = row.get("session_id").ok_or("missing session id")?.text()?;
        let data: serde_json::Value = row
            .get("data")
            .and_then(|v| v.text().ok())
            .and_then(|v| serde_json::from_str(v).ok())
            .unwrap_or_default();
        let hot = if data["role"] == "user" {
            2
        } else if data["role"] == "assistant"
            && data["time"]["completed"].is_null()
            && data["error"].is_null()
        {
            1
        } else {
            0
        };
        let created = match row.get("time_created") {
            Some(Cell::Integer(n)) => *n,
            _ => 0,
        };
        let updated = match row.get("time_updated") {
            Some(Cell::Integer(n)) => *n,
            _ => 0,
        };
        let completed = data["time"]["completed"].as_i64().unwrap_or(updated);
        self.connection(|c| {
            let tx = c.unchecked_transaction()?;
            let was_open: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM hb_scan_row WHERE ref=?1 AND table_name='message' AND row_key=?2 AND hot=1)",params![reference,key],|r|r.get(0))?;
            let newer: bool = if hot > 0 { tx.query_row("SELECT EXISTS(SELECT 1 FROM hb_scan_row WHERE ref=?1 AND table_name='message' AND owner=?2 AND hot=?3 AND hot>0 AND (created,row_key)>(?4,?5))",params![reference,owner,hot,created,key],|r|r.get(0))? } else { false };
            let hot = if newer { 0 } else { hot };
            if hot > 0 {
                tx.execute("UPDATE hb_scan_row SET hot=0 WHERE ref=?1 AND table_name='message' AND owner=?2 AND hot=?3 AND hot>0 AND row_key!=?4",params![reference,owner,hot,key])?;
                if hot == 1 { tx.execute("UPDATE hb_scan_row SET hot=0 WHERE ref=?1 AND table_name='part' AND owner=?2 AND message!=?3 AND hot>0",params![reference,owner,key])?; }
            } else if data["role"] == "assistant" {
                tx.execute("UPDATE hb_scan_row SET hot=0 WHERE ref=?1 AND table_name='part' AND message=?2 AND hot>0",params![reference,key])?;
                if was_open { tx.execute("UPDATE hb_scan_row SET hot_until=MAX(hot_until,?3) WHERE ref=?1 AND table_name='message' AND owner=?2 AND hot=2 AND hot>0",params![reference,owner,completed.saturating_add(incremental::USER_GRACE_MS)])?; }
            }
            if hot > 0 {
                tx.execute("UPDATE hb_scan_row SET hot=?4,read_at=?5,hot_until=?6 WHERE ref=?1 AND table_name=?2 AND row_key=?3",params![reference,table,key,hot,crate::now().0 as i64,if hot == 2 { updated.saturating_add(incremental::USER_GRACE_MS) } else { 0 }])?;
            } else {
                tx.execute("UPDATE hb_scan_row SET hot=0 WHERE ref=?1 AND table_name=?2 AND row_key=?3 AND hot>0",params![reference,table,key])?;
            }
            tx.commit()?;
            Ok(())
        })
    }

    fn part_seen(&self, reference: &str, table: &str, key: &str, row: &Row) -> Result<()> {
        if table != "part" {
            return Ok(());
        }
        let message = row.get("message_id").ok_or("missing message id")?.text()?;
        let data: serde_json::Value = row
            .get("data")
            .and_then(|v| v.text().ok())
            .and_then(|v| serde_json::from_str(v).ok())
            .unwrap_or_default();
        let open = (matches!(data["type"].as_str(), Some("text" | "reasoning"))
            && !data["time"]["start"].is_null()
            && data["time"]["end"].is_null())
            || (data["type"] == "tool"
                && matches!(
                    data["state"]["status"].as_str(),
                    Some("pending" | "running")
                ));
        if !open {
            return self.connection(|c| {
                c.prepare_cached("UPDATE hb_scan_row SET hot=0 WHERE ref=?1 AND table_name='part' AND row_key=?2 AND hot>0")?.execute(params![reference,key])?;
                Ok(())
            });
        }
        self.connection(|c| {
            let parent_open: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM hb_scan_row WHERE ref=?1 AND table_name='message' AND row_key=?2 AND hot=1)",params![reference,message],|r|r.get(0))?;
            c.execute("UPDATE hb_scan_row SET hot=?4,read_at=?5 WHERE ref=?1 AND table_name=?2 AND row_key=?3",params![reference,table,key,open && parent_open,crate::now().0 as i64])?;
            Ok(())
        })
    }

    pub(crate) fn prepare_changes(
        &self,
        reference: &str,
        path: &Path,
        allow_empty: bool,
    ) -> Result<Option<Prepared>> {
        self.prepare_changes_bounded(reference, path, allow_empty, u64::MAX)
    }

    pub(crate) fn prepare_changes_bounded(
        &self,
        reference: &str,
        path: &Path,
        allow_empty: bool,
        limit: u64,
    ) -> Result<Option<Prepared>> {
        self.prepare_bounded(reference, path, allow_empty, limit, false)
    }

    /// The first frame of a head-backup checkpoint: a cut with no base that
    /// starts the row log again at offset zero, the same shape as a stream's
    /// very first frame, so an importer can begin at it and needs nothing
    /// earlier. Every known row of the closure is marked changed and written
    /// whole, without comparing against the previous hashes and without
    /// tombstones. The frame is bounded like any other: rows that do not fit
    /// stay changed and follow in ordinary frames chained onto it, and the
    /// checkpoint is complete once no changed rows remain. Committing it
    /// replaces the reference's hashes with the rows it wrote.
    pub(crate) fn prepare_checkpoint_bounded(
        &self,
        reference: &str,
        path: &Path,
        limit: u64,
    ) -> Result<Option<Prepared>> {
        self.require_baseline(reference)?;
        self.connection(|c| {
            c.execute(
                "INSERT OR IGNORE INTO hb_scan_dirty(ref,table_name,row_key) SELECT ref,table_name,row_key FROM hb_scan_row WHERE ref=?1",
                [reference],
            )?;
            Ok(())
        })?;
        self.prepare_bounded(reference, path, true, limit, true)
    }

    fn prepare_bounded(
        &self,
        reference: &str,
        path: &Path,
        allow_empty: bool,
        limit: u64,
        checkpoint: bool,
    ) -> Result<Option<Prepared>> {
        // Unchanged rows are skipped and deletions found by comparing with the
        // previous hashes, which are only usable while they describe the cut.
        self.require_baseline(reference)?;
        let count: i64 = self.connection(|c| {
            Ok(c.query_row(
                "SELECT COUNT(*) FROM hb_scan_dirty WHERE ref=?1",
                [reference],
                |r| r.get(0),
            )?)
        })?;
        if count == 0 && !allow_empty {
            return Ok(None);
        }
        let snapshot = Snapshot::open_short(&self.config)?;
        let root = self.resolve(&snapshot, reference)?.ok_or("unknown_ref")?;
        let previous = self.index(reference)?;
        if previous
            .as_ref()
            .is_some_and(|p| p.format != snapshot.format)
        {
            return fail("incompatible_version");
        }
        let token = uuid::Uuid::new_v4().to_string();
        // The committed cut this preparation must replace. An ordinary cut
        // extends it; a checkpoint cut names no base but still replaces it,
        // so the store's compare-and-swap keeps the replaced cut.
        let replaces = previous.as_ref().map(|p| p.cut_id.clone());
        let cut = Cut {
            reference: reference.into(),
            cut_id: token.clone(),
            base_cut: if checkpoint { None } else { replaces.clone() },
            start_offset: if checkpoint {
                0
            } else {
                previous.as_ref().map_or(0, |p| p.end_offset)
            },
            format: snapshot.format.clone(),
            source_version: snapshot.source_version(&root)?,
        };
        let mut writer = None;
        let mut emitted = false;
        let mut after = (String::new(), String::new());
        loop {
            let keys: Vec<(String,String,String)> = self.connection(|c| {
                let mut q = c.prepare("SELECT d.table_name,d.row_key,COALESCE(r.owner,'') FROM hb_scan_dirty d LEFT JOIN hb_scan_row r ON r.ref=d.ref AND r.table_name=d.table_name AND r.row_key=d.row_key WHERE d.ref=?1 AND (d.table_name,d.row_key)>(?2,?3) ORDER BY d.table_name,d.row_key LIMIT 256")?;
                let rows = q.query_map(params![reference,after.0,after.1],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            })?;
            if keys.is_empty() {
                break;
            }
            let mut deltas = Vec::new();
            let mut cleared = Vec::new();
            let mut full = false;
            for (table, key, owner) in keys {
                after = (table.clone(), key.clone());
                let owned = self.connection(|c| {
                    Ok(c.query_row(
                        "SELECT EXISTS(SELECT 1 FROM hb_scan_owner WHERE ref=?1 AND session=?2)",
                        params![reference, owner],
                        |r| r.get::<_, bool>(0),
                    )?)
                })?;
                let payload = if owned {
                    self.payload(&snapshot.conn, &table, &key)?
                } else {
                    None
                };
                let prior: Option<String> = if checkpoint {
                    None
                } else {
                    self.connection(|c| Ok(c.query_row("SELECT hash FROM oc_rows_hash WHERE ref=?1 AND table_name=?2 AND row_key=?3",params![reference,table,key],|r|r.get(0)).optional()?))?
                };
                let (record, hash) = match payload {
                    Some((_, row)) => {
                        self.message_seen(reference, &table, &key, &row)?;
                        self.part_seen(reference, &table, &key, &row)?;
                        let hash = row_hash(&row);
                        if prior.as_deref() == Some(&hash) {
                            cleared.push((table, key, false));
                            continue;
                        }
                        (
                            Record::Row {
                                table: table.clone(),
                                key: key.clone(),
                                hash: hash.clone(),
                                row,
                            },
                            Some(hash),
                        )
                    }
                    None if prior.is_some() => (
                        Record::Deleted {
                            table: table.clone(),
                            key: key.clone(),
                            deleted: true,
                        },
                        None,
                    ),
                    None => {
                        cleared.push((table, key, true));
                        continue;
                    }
                };
                if writer.is_none() {
                    writer = Some(self.change_writer(path, &cut)?);
                }
                let bytes = serde_json::to_vec(&record)?.len() as u64 + 8;
                if writer.as_ref().unwrap().length.saturating_add(bytes) > limit {
                    if !emitted {
                        drop(writer);
                        let _ = std::fs::remove_file(path);
                        return Err("head_backup_backpressure".into());
                    }
                    full = true;
                    break;
                }
                write_frame(writer.as_mut().unwrap(), &record)?;
                emitted = true;
                deltas.push((table, key, hash));
            }
            self.connection(|c| {
                let tx = c.unchecked_transaction()?;
                for (table, key, hash) in deltas {
                    tx.prepare_cached("INSERT OR REPLACE INTO hb_scan_delta VALUES (?1,?2,?3,?4)")?
                        .execute(params![token, table, key, hash])?;
                }
                for (table, key, remove) in cleared {
                    tx.prepare_cached(
                        "DELETE FROM hb_scan_dirty WHERE ref=?1 AND table_name=?2 AND row_key=?3",
                    )?
                    .execute(params![reference, table, key])?;
                    if remove {
                        tx.prepare_cached(
                            "DELETE FROM hb_scan_row WHERE ref=?1 AND table_name=?2 AND row_key=?3",
                        )?
                        .execute(params![reference, table, key])?;
                    }
                }
                tx.commit()?;
                Ok(())
            })?;
            if full {
                break;
            }
        }
        if writer.is_none() && allow_empty {
            writer = Some(self.change_writer(path, &cut)?);
        }
        let Some(mut writer) = writer else {
            return Ok(None);
        };
        writer.flush()?;
        writer.inner.get_ref().sync_all()?;
        File::open(path.parent().ok_or("missing segment directory")?)?.sync_all()?;
        if let Err(error) = snapshot.conn.validate() {
            drop(writer);
            self.abort(&token)?;
            let _ = std::fs::remove_file(path);
            return Err(error);
        }
        let segment = Segment {
            path: path.into(),
            length: writer.length,
            sha256: format!("{:x}", writer.hash.finalize()),
        };
        let end_offset = cut
            .start_offset
            .checked_add(segment.length)
            .ok_or("offset overflow")?;
        // The cache records the preparation before the store does. A crash
        // between them leaves a cache entry no store preparation names, which
        // the next open drops; the reverse would let a commit find no delta.
        self.connection(|c| {
            c.execute(
                "INSERT INTO scan.hb_scan_cut(token,ref,base_cut) VALUES (?1,?2,?3)",
                params![token, reference, cut.base_cut],
            )?;
            Ok(())
        })?;
        scan_file::crash_point("prepare_scan_recorded")?;
        self.connection(|c| {
            let tx = c.unchecked_transaction()?;
            if index(&tx,reference)?.map(|i|i.cut_id) != replaces { return fail("stale_preparation"); }
            tx.execute("INSERT INTO oc_rows_prepare(token,ref,cut_id,base_cut,end_offset,format,path,length,sha256) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",params![token,reference,cut.cut_id,replaces,i64::try_from(end_offset)?,cut.format,path.to_str().ok_or("non-UTF-8 segment path")?,i64::try_from(segment.length)?,segment.sha256])?;
            tx.commit()?;
            Ok(())
        })?;
        Ok(Some(Prepared {
            token,
            cut,
            segment,
            end_offset,
        }))
    }

    fn change_writer(&self, path: &Path, cut: &Cut) -> Result<DigestWriter<BufWriter<File>>> {
        let mut writer = DigestWriter {
            inner: BufWriter::new(OpenOptions::new().write(true).create_new(true).open(path)?),
            length: 0,
            hash: Sha256::new(),
        };
        writer.write_all(MAGIC)?;
        write_frame(&mut writer, cut)?;
        Ok(writer)
    }
}
