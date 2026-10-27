//! Only a complete listing of local registry heads can mark a head for retirement;
//! failing to find its native session is not enough.
use super::*;
const ABSENCE_SECONDS: u64 = 7 * 24 * 60 * 60;
impl Backup {
    pub(super) fn retain_heads(&self, listing: &HeadListing, now: u64) -> Result<()> {
        self.store.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            for (reference, identity) in &listing.identities {
                tx.execute("INSERT INTO hb_retention VALUES (?1,?2,?3,NULL) ON CONFLICT(ref) DO UPDATE SET identity=excluded.identity,last_seen=excluded.last_seen,absent_since=NULL", params![reference,identity,now])?;
            }
            let rows: Vec<(String,String)> = {
                let mut q = tx.prepare("SELECT ref,identity FROM hb_retention")?;
                let rows = q.query_map([], |r|Ok((r.get(0)?,r.get(1)?)))?;
                rows.collect::<rusqlite::Result<_>>()?
            };
            for (reference, identity) in rows {
                if listing.local_identities.contains(&identity) {
                    tx.execute("UPDATE hb_retention SET last_seen=?2,absent_since=NULL WHERE ref=?1", params![reference,now])?;
                } else {
                    tx.execute("UPDATE hb_retention SET absent_since=COALESCE(absent_since,?2) WHERE ref=?1", params![reference,now])?;
                }
            }
            tx.commit()
        })?;
        let expired: Vec<String> = self.store.with_conn(|c| {
            let mut q = c.prepare(
                "SELECT ref FROM hb_retention WHERE absent_since IS NOT NULL AND absent_since<=?1",
            )?;
            let rows = q.query_map([now.saturating_sub(ABSENCE_SECONDS)], |r| r.get(0))?;
            rows.collect()
        })?;
        for reference in expired {
            let lock = self.head_lock(&reference);
            let Ok(_head) = lock.lock() else {
                self.notice_ref(&reference, &reference, "head_backup_head_poisoned");
                continue;
            };
            if let Err(error) = self.prune_head(&reference) {
                self.notice_ref(
                    &reference,
                    &reference,
                    &format!("head_backup_retention_deferred: {error}"),
                );
            }
        }
        Ok(())
    }
    /// Records, for status, each head this store has backed up whose registry
    /// row the listing could no longer read as a head: a residence that changed
    /// harness, address or state stops its backup, and that must be visible by
    /// name rather than only in a log line. The stream itself is kept.
    pub(super) fn record_unlisted(&self, listing: &HeadListing) -> Result<()> {
        let mut unlisted = Vec::new();
        for skipped in &listing.skipped {
            let references: Vec<String> = self.store.with_conn(|c| {
                let mut q =
                    c.prepare("SELECT ref FROM hb_retention WHERE identity=?1 ORDER BY ref")?;
                let rows = q.query_map([&skipped.identity], |r| r.get(0))?;
                rows.collect()
            })?;
            for reference in references {
                unlisted.push(serde_json::json!({"name":skipped.name,"ref":reference,"reason":skipped.reason}));
            }
        }
        unlisted.sort_by(|a, b| a["ref"].as_str().cmp(&b["ref"].as_str()));
        self.runtime
            .lock()
            .map_err(|_| "head_backup_mutex_poisoned")?
            .unlisted = unlisted;
        Ok(())
    }
    fn prune_head(&self, reference: &str) -> Result<()> {
        let fences: Vec<(String,String)> = self.store.with_conn(|c| {
            let mut q = c.prepare("SELECT s.record,COALESCE(m.step,'unknown') FROM harness_agent_session s JOIN harness_agent_fence f ON f.session=s.session LEFT JOIN harness_agent_move m ON m.cut=f.cut")?;
            let rows = q.query_map([],|r|Ok((r.get(0)?,r.get(1)?)))?;
            rows.collect()
        })?;
        for (record, step) in fences {
            let record: SessionRecord = serde_json::from_str(&record)?;
            if record.reference().is_some_and(|r| r.r#ref == reference)
                && !matches!(step.as_str(), "exported" | "activated" | "aborted")
            {
                return Ok(());
            }
        }
        let Some(state) = self.state(reference)? else {
            return Ok(());
        };
        if state.prepared.is_some()
            || state.uploaded != state.stream.length
            || !self.digests.fully_durable(&state.stream)?
        {
            return Ok(());
        }
        let pending: bool = self.store.with_conn(|c| c.query_row("SELECT EXISTS(SELECT 1 FROM hs_admit WHERE path=?1) OR EXISTS(SELECT 1 FROM hb_move WHERE ref=?2 AND json_extract(state,'$.incoming')=1)", params![state.stream.path.to_str(),reference], |r|r.get(0)))?;
        if pending {
            return Ok(());
        }
        if self.opencode.is_some() {
            let row_recovery: bool = self.store.with_conn(|c| c.query_row("SELECT EXISTS(SELECT 1 FROM oc_rows_prepare WHERE ref=?1) OR EXISTS(SELECT 1 FROM oc_agent_bundle WHERE ref=?1 AND json_extract(bundle,'$.aborted')=1 AND COALESCE(json_extract(bundle,'$.repaired'),0)=0)", [reference], |r|r.get(0)))?;
            if row_recovery {
                return Ok(());
            }
        }
        // Journaled before the rows go, so a restored copy of `store.db` from before
        // this prune has the same rows erased when it is opened or placed. The erase is
        // the one the journal's replay runs, keyed by the stream reference alone.
        self.store
            .remove(crate::removals::HEAD_BACKUP_STREAM, [reference], |tx, _| {
                erase_stream(tx, reference)
            })
            .map_err(|error| crate::removals::describe(&error))?;
        if let Some(p) = &self.opencode {
            p.engine.forget_observation(reference)?;
        }
        // Move history can still reference a durable spool. Preserve it until
        // normal startup cleanup proves that no journal needs it.
        let referenced: bool = self.store.with_conn(|c| {
            let has_rows: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='oc_agent_bundle')",
                [],
                |r| r.get(0),
            )?;
            let mut q = c.prepare(if has_rows {
                "SELECT state FROM hb_move UNION ALL SELECT bundle FROM oc_agent_bundle"
            } else {
                "SELECT state FROM hb_move"
            })?;
            let values = q
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(values.iter().any(|s| {
                serde_json::from_str::<Value>(s)
                    .map_or(true, |v| contains_path(&v, &state.stream.path))
            }))
        })?;
        if !referenced {
            self.digests.forget(&state.stream.path)?;
            if state.stream.path.exists() {
                std::fs::remove_dir_all(&state.stream.path)?;
            }
        }
        Ok(())
    }
}

/// Delete every database row that describes the head-backup stream `reference`.
///
/// Shared by the live prune and the removals journal's replay, which may run on a
/// restored copy whose schema predates some of these tables (replay runs before the
/// module's migrations), so a missing table is skipped. The OpenCode scan rows are
/// deleted whenever their tables exist: the replay cannot know whether OpenCode rows
/// were configured when the prune ran, and a pruned stream's scan rows describe
/// nothing either way. Deleting rows that are already gone succeeds, so a record can
/// be replayed onto any copy any number of times.
pub(crate) fn erase_stream(
    tx: &rusqlite::Transaction<'_>,
    reference: &str,
) -> rusqlite::Result<()> {
    // The scan tables live in the attached scan file while the module runs and
    // are absent when the removals journal replays at store open; either way
    // the unqualified name reaches the one copy that exists.
    let exists = |table: &str| -> rusqlite::Result<bool> {
        tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_list WHERE type='table' AND name=?1)",
            [table],
            |r| r.get(0),
        )
    };
    for table in [
        "hb_state",
        "hb_head",
        "hb_retention",
        "hb_recovery",
        "hb_pause",
        "hb_retry",
        "hb_checkpoint",
        "hb_checkpoint_span",
        "hb_scan_row",
        "hb_scan_dirty",
        "hb_scan_owner",
        "oc_rows_hash",
        "oc_rows_hash_cut",
        "oc_rows_cut",
        "oc_agent_stream",
    ] {
        if exists(table)? {
            tx.execute(&format!("DELETE FROM {table} WHERE ref=?1"), [reference])?;
        }
    }
    if exists("hb_scan_state")? {
        for key in crate::opencode_rows::scan_file::state_keys(reference) {
            tx.execute("DELETE FROM hb_scan_state WHERE key=?1", [key])?;
        }
        tx.execute(
            "DELETE FROM hb_scan_state WHERE key='census' AND json_extract(data,'$.reference')=?1",
            [reference],
        )?;
    }
    Ok(())
}
fn contains_path(value: &Value, path: &std::path::Path) -> bool {
    match value {
        Value::String(s) => std::path::Path::new(s) == path,
        Value::Array(v) => v.iter().any(|v| contains_path(v, path)),
        Value::Object(v) => v.values().any(|v| contains_path(v, path)),
        _ => false,
    }
}
