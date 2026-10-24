//! Pause metadata is separate so older binaries can keep writing two-column hb_pause rows.
use super::*;

pub(super) fn migrate(store: &SqliteStore) -> Result<()> {
    if store.migrate("harness_head_backup_pause_detail", &[Migration {
        version: 1,
        statements: "CREATE TABLE hb_pause_detail(ref TEXT PRIMARY KEY,code TEXT NOT NULL,started_at INTEGER,cause TEXT NOT NULL);
            CREATE TABLE hb_retry(ref TEXT PRIMARY KEY,attempts INTEGER NOT NULL,next_attempt_at INTEGER NOT NULL,code TEXT NOT NULL,cause TEXT NOT NULL);
            CREATE TRIGGER hb_pause_detail_delete AFTER DELETE ON hb_pause BEGIN DELETE FROM hb_pause_detail WHERE ref=OLD.ref; END;
            CREATE TRIGGER hb_pause_detail_insert AFTER INSERT ON hb_pause BEGIN
                INSERT OR REPLACE INTO hb_pause_detail VALUES(NEW.ref,NEW.code,unixepoch(),'pause written without detail by an older build'); END;
            INSERT INTO hb_pause_detail SELECT ref,code,NULL,'pause predates detail recording; original time and cause unknown' FROM hb_pause;",
    }])?.store_ahead() {
        return Err("head_backup_pause_detail_schema_ahead".into());
    }
    Ok(())
}

pub(super) fn record(
    store: &SqliteStore,
    reference: &str,
    code: &str,
    cause: &str,
    now: u64,
) -> Result<()> {
    store.with_conn(|c| {
        let tx = c.unchecked_transaction()?;
        tx.execute(
            "DELETE FROM hb_pause WHERE ref=?1 AND code<>?2",
            params![reference, code],
        )?;
        let inserted = tx.execute(
            "INSERT OR IGNORE INTO hb_pause VALUES (?1,?2)",
            params![reference, code],
        )?;
        if inserted > 0 {
            tx.execute(
                "UPDATE hb_pause_detail SET started_at=?2,cause=?3 WHERE ref=?1 AND code=?4",
                params![reference, now, cause, code],
            )?;
        }
        tx.execute("DELETE FROM hb_retry WHERE ref=?1", [reference])?;
        tx.commit()
    })?;
    Ok(())
}

impl Backup {
    pub(super) fn retry_due(&self, reference: &str, now: u64) -> Result<bool> {
        Ok(self.store.with_read(|c| {
            c.query_row(
                "SELECT NOT EXISTS(SELECT 1 FROM hb_retry WHERE ref=?1 AND next_attempt_at>?2)",
                params![reference, now],
                |r| r.get(0),
            )
        })?)
    }
    pub(super) fn clear_retry(&self, reference: &str) -> Result<()> {
        self.store.with_conn(|c| {
            c.execute("DELETE FROM hb_retry WHERE ref=?1", [reference])?;
            Ok(())
        })?;
        Ok(())
    }
    pub(super) fn retry_later(&self, reference: &str, cause: &str, now: u64) -> Result<()> {
        let code = cause
            .split("code=")
            .nth(1)
            .and_then(|s| s.split(';').next())
            .unwrap_or(cause);
        self.store.with_conn(|c| {
            let attempts = c
                .query_row(
                    "SELECT attempts FROM hb_retry WHERE ref=?1",
                    [reference],
                    |r| r.get::<_, u32>(0),
                )
                .optional()?
                .unwrap_or(0)
                .saturating_add(1)
                .min(6);
            let delay = (CHECK_SECONDS * (1_u64 << (attempts - 1))).min(30 * 60);
            c.execute(
                "INSERT OR REPLACE INTO hb_retry VALUES(?1,?2,?3,?4,?5)",
                params![reference, attempts, now.saturating_add(delay), code, cause],
            )?;
            Ok(())
        })?;
        Ok(())
    }
    pub(super) fn retry_status(&self) -> Result<Value> {
        Ok(self.store.with_read(|c| {
            let mut query = c.prepare("SELECT ref,code,cause,next_attempt_at FROM hb_retry ORDER BY ref")?;
            let rows = query.query_map([], |r| Ok(serde_json::json!({"ref":r.get::<_,String>(0)?,"state":"retrying","code":r.get::<_,String>(1)?,"cause":r.get::<_,String>(2)?,"next_attempt_at":r.get::<_,i64>(3)?})))?;
            Ok(Value::Array(rows.collect::<rusqlite::Result<Vec<_>>>()?))
        })?)
    }
    pub(super) fn old_lease_pause(&self, reference: &str) -> Result<bool> {
        Ok(self.store.with_read(|c| c.query_row("SELECT EXISTS(SELECT 1 FROM hb_pause p JOIN hb_pause_detail d ON d.ref=p.ref WHERE p.ref=?1 AND p.code='head_backup_lease_refused' AND (d.cause LIKE 'pause predates detail%' OR d.cause LIKE 'pause written without detail%'))", [reference], |r|r.get(0)))?)
    }
    pub(super) fn resume_old_lease(&self, head: &Head, door: &dyn Door) -> Result<()> {
        let reference = head.reference();
        let state = self.state(&reference)?.ok_or("backup_baseline_missing")?;
        self.cloud_end(&reference, &state, door)?;
        self.store.with_conn(|c| {
            c.execute("DELETE FROM hb_pause WHERE ref=?1", [&reference])?;
            Ok(())
        })?;
        tracing::info!(head = %head.name, %reference, "head backup legacy lease pause lifted after durable offset verification");
        // A later real batch re-takes an expired lease through normal admission.
        // With no new bytes there is nothing to admit or re-take now.
        Ok(())
    }

    pub(super) fn pause_status(&self) -> Result<Value> {
        Ok(self.store.with_read(|c| {
            let mut query = c.prepare("SELECT p.ref,p.code,d.started_at,d.cause FROM hb_pause p LEFT JOIN hb_pause_detail d ON d.ref=p.ref AND d.code=p.code ORDER BY p.ref")?;
            let rows = query.query_map([], |row| Ok(serde_json::json!({
                "ref": row.get::<_,String>(0)?, "code": row.get::<_,String>(1)?,
                "started_at": row.get::<_,Option<i64>>(2)?, "cause": row.get::<_,Option<String>>(3)?,
            })))?;
            Ok(Value::Array(rows.collect::<rusqlite::Result<Vec<_>>>()?))
        })?)
    }

    pub(super) fn recheck_pi_pauses(&self) -> Result<()> {
        let heads = self.store.with_read(|c| {
            let mut query = c.prepare("SELECT h.ref,h.native,h.project FROM hb_head h JOIN hb_pause p ON p.ref=h.ref WHERE h.harness='pi' AND p.code='pi_session_rewritten'")?;
            let rows = query.query_map([], |row| Ok(Head {
                name: row.get(0)?, harness: "pi".into(), native_id: row.get(1)?, project_root: row.get(2)?,
            }))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let Some(root) = &self.config.pi_sessions else {
            return Ok(());
        };
        for head in heads {
            let Some(mut state) = self.state(&head.reference())? else {
                continue;
            };
            if state.native_guards.is_none() {
                continue;
            }
            let mut checked = state.clone();
            checked.native_stamp.clear();
            // Recovery must see a real file and matching content, not the missing-file
            // allowance used during ordinary session discovery.
            if let Ok(Some(identity)) = pi::check_known(root, &head, &checked, Some(&self.digests))
            {
                state.native_identity = Some(identity);
                self.save(&head.reference(), &state)?;
                self.store.with_conn(|c| {
                    c.execute("DELETE FROM hb_pause WHERE ref=?1", [head.reference()])?;
                    Ok(())
                })?;
                tracing::info!(head = %head.name, reference = %head.reference(), "head backup pause lifted after file identity and content verification");
            }
        }
        Ok(())
    }
}
