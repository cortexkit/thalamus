//! Uses OpenCode's existing tables without adding indexes or triggers. Rowids
//! discover inserts, and open messages/parts are rechecked by primary key. The
//! separate reconciliation census has a per-poll metadata budget.
use super::*;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

pub(crate) const TAIL_ROWS: usize = 64;
pub(crate) const RECONCILE_ROWS: usize = 4096;
// OpenCode schedules summary updates asynchronously at model-step boundaries,
// with no completion deadline. Check a user for five minutes after its update,
// while its assistant is unfinished, and five minutes after observed completion.
// Later edits are handled by reconciliation rather than keeping old users hot.
pub(crate) const USER_GRACE_MS: i64 = 5 * 60 * 1000;
const TODO_SMALL_LIMIT: usize = 1024;
const PAGE: usize = 256;

pub(super) struct Fence {
    version: i64,
    heads: Vec<(String, String)>,
    last_poll: i64,
    reconcile_needed: bool,
}

#[derive(Default)]
pub(crate) struct Reads {
    pub payload_rows: AtomicU64,
    pub part_rows: AtomicU64,
    pub payload_bytes: AtomicU64,
    pub metadata_rows: AtomicU64,
    pub metadata_bytes: AtomicU64,
    pub point_queries: AtomicU64,
    holds: std::sync::Mutex<HashMap<&'static str, HoldSummary>>,
}

#[derive(Default, Serialize)]
struct HoldSummary {
    queries: u64,
    max_us: u64,
}
pub(super) struct Hold<'a> {
    reads: &'a Reads,
    label: &'static str,
    started: std::time::Instant,
}
impl Drop for Hold<'_> {
    fn drop(&mut self) {
        if let Ok(mut holds) = self.reads.holds.lock() {
            let summary = holds.entry(self.label).or_default();
            summary.queries += 1;
            summary.max_us = summary
                .max_us
                .max(self.started.elapsed().as_micros() as u64);
        }
    }
}
impl Reads {
    pub(super) fn hold(&self, label: &'static str) -> Hold<'_> {
        Hold {
            reads: self,
            label,
            started: std::time::Instant::now(),
        }
    }
    fn metadata(&self, rows: &[Meta]) {
        self.metadata_rows
            .fetch_add(rows.len() as u64, Ordering::Relaxed);
        self.metadata_bytes.fetch_add(
            rows.iter()
                .map(|r| {
                    24 + r.key.len() as u64
                        + r.owner.len() as u64
                        + r.message.len() as u64
                        + r.parent.as_ref().map_or(0, |p| p.len() as u64)
                })
                .sum(),
            Ordering::Relaxed,
        );
    }
    #[cfg(test)]
    pub(crate) fn queries(&self, label: &str) -> u64 {
        self.holds
            .lock()
            .unwrap()
            .get(label)
            .map_or(0, |h| h.queries)
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn snapshot(&self) -> serde_json::Value {
        let holds = self
            .holds
            .lock()
            .map(|mut h| std::mem::take(&mut *h))
            .unwrap_or_default();
        serde_json::json!({"payload_rows":self.payload_rows.load(Ordering::Relaxed),"payload_bytes":self.payload_bytes.load(Ordering::Relaxed),"metadata_rows":self.metadata_rows.load(Ordering::Relaxed),"metadata_bytes":self.metadata_bytes.load(Ordering::Relaxed),"point_queries":self.point_queries.load(Ordering::Relaxed),"read_holds":holds})
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Meta {
    rowid: i64,
    key: String,
    owner: String,
    updated: i64,
    message: String,
    created: i64,
    parent: Option<String>,
}

#[derive(Default, Serialize, Deserialize)]
struct Position {
    rowid: i64,
    created: i64,
    id: String,
}

#[derive(Serialize, Deserialize)]
struct Census {
    #[serde(default)]
    observation: u64,
    #[serde(default)]
    native_stamp: Option<native::FileStamp>,
    reference: String,
    sessions: Vec<String>,
    session: usize,
    table: usize,
    position: Position,
    generation: i64,
}

fn columns(table: &str) -> &'static str {
    match table {
        "session" => "rowid,id,id,time_updated,'',time_created,parent_id",
        "message" => "rowid,id,session_id,time_updated,'',time_created,NULL",
        "part" => "rowid,id,session_id,time_updated,message_id,time_created,NULL",
        "todo" => "rowid,position,session_id,time_updated,'',time_created,NULL",
        _ => unreachable!(),
    }
}

fn meta(table: &str, row: &rusqlite::Row<'_>) -> rusqlite::Result<Meta> {
    let owner: String = row.get(2)?;
    let key = if table == "todo" {
        serde_json::to_string(&(owner.clone(), row.get::<_, i64>(1)?)).unwrap()
    } else {
        row.get(1)?
    };
    Ok(Meta {
        rowid: row.get(0)?,
        key,
        owner,
        updated: row.get(3)?,
        message: row.get(4)?,
        created: row.get(5)?,
        parent: row.get(6)?,
    })
}

impl Engine {
    fn observed_connection(&self) -> Result<std::sync::MutexGuard<'_, Option<native::Reader>>> {
        let mut slot = self
            .observer
            .lock()
            .map_err(|_| "head_backup_observer_poisoned")?;
        if slot
            .as_ref()
            .is_some_and(|reader| reader.validate().is_err())
        {
            *slot = None;
            self.fast_generation
                .lock()
                .map_err(|_| "head_backup_observer_poisoned")?
                .clear();
        }
        if slot.is_none() {
            *slot = Some(self.change_connection()?);
        }
        Ok(slot)
    }
    pub(crate) fn closed_observation_complete(&self, heads: &[(String, String)]) -> Result<bool> {
        let Some(stamp) = native::ReadGuard::capture(&self.config.database)?.closed_stamp() else {
            return Ok(false);
        };
        for (reference, _) in heads {
            if self.scan_state::<native::FileStamp>(&format!("closed_seen:{reference}"))?
                != Some(stamp.clone())
            {
                return Ok(false);
            }
        }
        Ok(true)
    }
    pub(crate) fn enable_incremental(&self) -> Result<()> {
        if self
            .store
            .migrate(
                "harness_head_backup_scan",
                &[Migration {
                    version: 1,
                    statements: include_str!("incremental.sql"),
                }],
            )?
            .store_ahead()
        {
            return fail("head_backup_scan_schema_ahead");
        }
        // The tables themselves live in the attached scan file.
        self.connection(super::scan_file::drop_shadowing)
    }

    fn scan_state<T: serde::de::DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        let value: Option<String> = self.connection(|c| {
            Ok(
                c.query_row("SELECT data FROM hb_scan_state WHERE key=?1", [key], |r| {
                    r.get(0)
                })
                .optional()?,
            )
        })?;
        value
            .map(|s| serde_json::from_str(&s).map_err(Into::into))
            .transpose()
    }

    fn save_scan<T: Serialize>(&self, key: &str, value: &T) -> Result<()> {
        let value = serde_json::to_string(value)?;
        self.connection(|c| {
            c.execute(
                "INSERT OR REPLACE INTO hb_scan_state VALUES (?1,?2)",
                params![key, value],
            )?;
            Ok(())
        })
    }

    fn owners(&self, session: &str, active: &HashSet<String>) -> Result<Vec<String>> {
        self.connection(|c| {
            let mut q = c.prepare("SELECT ref FROM hb_scan_owner WHERE session=?1")?;
            let rows = q.query_map([session], |r| r.get::<_, String>(0))?;
            Ok(rows
                .collect::<rusqlite::Result<Vec<_>>>()?
                .into_iter()
                .filter(|r| active.contains(r))
                .collect())
        })
    }

    fn dirty(&self, reference: &str, table: &str, key: &str) -> Result<()> {
        self.connection(|c| {
            c.execute(
                "INSERT OR IGNORE INTO hb_scan_dirty VALUES (?1,?2,?3)",
                params![reference, table, key],
            )?;
            Ok(())
        })
    }

    fn remember(
        &self,
        reference: &str,
        table: &str,
        row: &Meta,
        seen: Option<i64>,
        force: bool,
    ) -> Result<()> {
        self.remember_page(reference, table, std::slice::from_ref(row), seen, force)
    }

    fn remember_page(
        &self,
        reference: &str,
        table: &str,
        rows: &[Meta],
        seen: Option<i64>,
        force: bool,
    ) -> Result<()> {
        self.connection(|c| {
            let tx = c.unchecked_transaction()?;
            for row in rows {
                let prior: Option<(i64, i64)> = tx.prepare_cached("SELECT rowid_value,updated FROM hb_scan_row WHERE ref=?1 AND table_name=?2 AND row_key=?3")?.query_row(params![reference, table, row.key], |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
                if prior == Some((row.rowid,row.updated)) && seen.is_none() && !force { continue; }
                if (force || prior != Some((row.rowid, row.updated))) && (table != "session" || prior.is_none() || seen.is_some() || force) {
                    tx.prepare_cached("INSERT OR IGNORE INTO hb_scan_dirty VALUES (?1,?2,?3)")?.execute(params![reference, table, row.key])?;
                }
                tx.prepare_cached("INSERT INTO hb_scan_row(ref,table_name,row_key,rowid_value,updated,owner,message,created,seen) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9) ON CONFLICT(ref,table_name,row_key) DO UPDATE SET rowid_value=excluded.rowid_value,updated=excluded.updated,owner=excluded.owner,message=excluded.message,created=excluded.created,seen=CASE WHEN ?9=0 THEN hb_scan_row.seen ELSE ?9 END")?.execute(params![reference,table,row.key,row.rowid,row.updated,row.owner,row.message,row.created,seen.unwrap_or(0)])?;
            }
            tx.commit()?;
            Ok(())
        })
    }

    fn page(
        &self,
        conn: &native::Reader,
        session: &str,
        table: &str,
        position: &Position,
        limit: usize,
    ) -> Result<Vec<Meta>> {
        conn.read(|raw| self.page_unchecked(raw, session, table, position, limit))
    }
    fn page_unchecked(
        &self,
        conn: &Connection,
        session: &str,
        table: &str,
        position: &Position,
        limit: usize,
    ) -> Result<Vec<Meta>> {
        let _hold = self.reads.hold(match table {
            "session" => "session_metadata",
            "message" => "message_metadata",
            "part" => "part_metadata",
            _ => "todo_metadata",
        });
        let owner = if table == "session" {
            "id"
        } else {
            "session_id"
        };
        let (predicate, order, cursor) = if table == "message" {
            (
                "(time_created,id)>(?2,?3)",
                "time_created,id",
                position.created,
            )
        } else {
            ("rowid>?2 AND ?3 IS NOT NULL", "rowid", position.rowid)
        };
        let sql = format!(
            "SELECT {} FROM {table} WHERE {owner}=?1 AND {predicate} ORDER BY {order} LIMIT ?4",
            columns(table)
        );
        let mut statement = conn.prepare_cached(&sql)?;
        let rows = statement.query_map(params![session, cursor, position.id, limit], |r| {
            meta(table, r)
        })?;
        let rows = rows.collect::<rusqlite::Result<Vec<_>>>()?;
        self.reads.metadata(&rows);
        Ok(rows)
    }

    fn closure(&self, conn: &native::Reader, reference: &str, native: &str) -> Result<Vec<String>> {
        let hold = self.reads.hold("closure");
        let sessions = conn.read(|conn| {
            let mut q = conn.prepare("WITH RECURSIVE c(id) AS (SELECT id FROM session WHERE id=?1 UNION SELECT s.id FROM session s JOIN c ON s.parent_id=c.id) SELECT id FROM c ORDER BY id")?;
            let rows = q.query_map([native], |r| r.get::<_, String>(0))?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        drop(hold);
        if sessions.is_empty() {
            return fail("unknown_ref");
        }
        self.connection(|c| {
            let tx = c.unchecked_transaction()?;
            tx.execute("DELETE FROM hb_scan_owner WHERE ref=?1", [reference])?;
            for session in &sessions {
                tx.execute(
                    "INSERT INTO hb_scan_owner VALUES (?1,?2)",
                    params![session, reference],
                )?;
            }
            tx.commit()?;
            Ok(())
        })?;
        Ok(sessions)
    }

    fn bootstrap(&self, conn: &native::Reader, reference: &str, native: &str) -> Result<()> {
        let sessions = self.closure(conn, reference, native)?;
        for session in sessions {
            for table in scan::TABLES {
                let mut position = Position::default();
                loop {
                    let rows = self.page(conn, &session, table, &position, PAGE)?;
                    if rows.is_empty() {
                        break;
                    }
                    self.remember_page(reference, table, &rows, None, true)?;
                    for row in rows {
                        position = Position {
                            rowid: row.rowid,
                            created: row.created,
                            id: row.key.clone(),
                        };
                    }
                }
            }
        }
        conn.validate()?;
        if let Some(stamp) = conn.closed_stamp() {
            self.save_scan(&format!("closed_seen:{reference}"), &stamp)?;
        }
        self.save_scan(&format!("initialized:{reference}"), &true)
    }
}

impl Engine {
    fn point_meta(&self, conn: &native::Reader, table: &str, key: &str) -> Result<Option<Meta>> {
        conn.read(|raw| self.point_meta_unchecked(raw, table, key))
    }
    fn point_meta_unchecked(
        &self,
        conn: &Connection,
        table: &str,
        key: &str,
    ) -> Result<Option<Meta>> {
        self.reads.point_queries.fetch_add(1, Ordering::Relaxed);
        let _hold = self.reads.hold("point_metadata");
        if table == "todo" {
            let (session, position): (String, i64) = serde_json::from_str(key)?;
            let sql = format!(
                "SELECT {} FROM todo WHERE session_id=?1 AND position=?2",
                columns(table)
            );
            return Ok(conn
                .prepare_cached(&sql)?
                .query_row(params![session, position], |r| meta(table, r))
                .optional()?);
        }
        let sql = format!("SELECT {} FROM {table} WHERE id=?1", columns(table));
        Ok(conn
            .prepare_cached(&sql)?
            .query_row([key], |r| meta(table, r))
            .optional()?)
    }

    fn observe_meta(
        &self,
        conn: &native::Reader,
        table: &str,
        row: &Meta,
        active: &HashSet<String>,
    ) -> Result<()> {
        if table == "session" {
            if let Some(parent) = &row.parent {
                for reference in self.owners(parent, active)? {
                    self.connection(|c| {
                        c.execute(
                            "INSERT OR IGNORE INTO hb_scan_owner VALUES (?1,?2)",
                            params![row.key, reference],
                        )?;
                        Ok(())
                    })?;
                }
            }
        }
        for reference in self.owners(&row.owner, active)? {
            self.remember(&reference, table, row, None, false)?;
        }
        let _ = conn;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn observe_heads(&self, heads: &[(String, String)], now: i64) -> Result<()> {
        self.observe_fast(heads, now)?;
        self.reconcile_budget(heads, now, RECONCILE_ROWS)
    }

    pub(crate) fn reconciliation_target(
        &self,
        heads: &[(String, String)],
    ) -> Result<Option<String>> {
        if let Some(census) = self.scan_state::<Census>("census")? {
            if heads.iter().any(|(r, _)| r == &census.reference) {
                return Ok(Some(census.reference));
            }
        }
        let after = self
            .scan_state::<String>("rotation_after")?
            .unwrap_or_default();
        let mut refs = Vec::new();
        for (reference, _) in heads {
            if self.reconciliation_needed(reference)? {
                refs.push(reference.clone());
            }
        }
        if refs.is_empty() {
            refs = heads.iter().map(|(r, _)| r.clone()).collect();
        }
        refs.sort();
        Ok(refs
            .iter()
            .find(|r| **r > after)
            .or_else(|| refs.first())
            .cloned())
    }

    pub(crate) fn reconciliation_needed(&self, reference: &str) -> Result<bool> {
        if let Some(fence) = self
            .fast_generation
            .lock()
            .map_err(|_| "head_backup_observer_poisoned")?
            .get(reference)
        {
            return Ok(fence.reconcile_needed);
        }
        Ok(self
            .scan_state::<bool>(&format!("reconcile_needed:{reference}"))?
            .unwrap_or(false))
    }
    fn reconciled(&self, reference: &str) -> Result<()> {
        self.save_scan(&format!("reconcile_needed:{reference}"), &false)?;
        if let Some(fence) = self
            .fast_generation
            .lock()
            .map_err(|_| "head_backup_observer_poisoned")?
            .get_mut(reference)
        {
            fence.reconcile_needed = false;
        }
        Ok(())
    }

    pub(crate) fn reconcile_budget(
        &self,
        heads: &[(String, String)],
        now: i64,
        budget: usize,
    ) -> Result<()> {
        let slot = self.observed_connection()?;
        self.reconcile(slot.as_ref().unwrap(), heads, now, budget)
    }

    pub(crate) fn observe_fast(&self, heads: &[(String, String)], now: i64) -> Result<()> {
        for head in heads {
            self.observe_fast_head(std::slice::from_ref(head), now)?;
        }
        Ok(())
    }
    fn observe_fast_head(&self, heads: &[(String, String)], now: i64) -> Result<()> {
        let reference = &heads[0].0;
        let high_key = format!("highwater:{reference}");
        let poll_key = format!("last_poll:{reference}");
        let slot = self.observed_connection()?;
        let conn = slot.as_ref().unwrap();
        let version: i64 = {
            let _hold = self.reads.hold("global_fence");
            conn.read(|conn| Ok(conn.query_row("PRAGMA data_version", [], |r| r.get(0))?))?
        };
        // An unchanged database can skip discovery altogether. A changed
        // database still permits only bounded metadata work, never a full payload scan.
        let mut generations = self
            .fast_generation
            .lock()
            .map_err(|_| "head_backup_observer_poisoned")?;
        let last_poll = generations.get(reference).map(|f| f.last_poll);
        if let Some(old) = generations
            .get_mut(reference)
            .filter(|old| old.version == version && old.heads.as_slice() == heads)
        {
            old.last_poll = now;
            return Ok(());
        }
        drop(generations);
        let active: HashSet<_> = heads
            .iter()
            .map(|(reference, _)| reference.clone())
            .collect();
        let initialized =
            self.scan_state::<bool>(&format!("initialized:{reference}"))? == Some(true);
        // Bootstrap already visits every row. Later native writes (or a cold
        // restart with no trustworthy data_version) schedule the bounded census.
        let reconcile_needed = initialized;
        let observation = self
            .scan_state::<u64>(&format!("observation:{reference}"))?
            .unwrap_or(0)
            .saturating_add(1);
        self.save_scan(&format!("observation:{reference}"), &observation)?;
        self.save_scan(&format!("reconcile_needed:{reference}"), &reconcile_needed)?;
        let mut high: HashMap<String, i64> = match self
            .scan_state(&high_key)?
            .or(self.scan_state("highwater")?)
        {
            Some(value) => value,
            None => {
                let mut value = HashMap::new();
                for table in ["session", "message", "part"] {
                    value.insert(
                        table.to_owned(),
                        conn.read(|conn| {
                            Ok(conn.query_row(
                                &format!("SELECT COALESCE(MAX(rowid),0) FROM {table}"),
                                [],
                                |r| r.get(0),
                            )?)
                        })?,
                    );
                }
                self.save_scan(&high_key, &value)?;
                value
            }
        };
        for (reference, native) in heads {
            if self.scan_state::<bool>(&format!("initialized:{reference}"))? != Some(true) {
                self.bootstrap(conn, reference, native)?;
            }
        }
        for table in ["session", "message", "part"] {
            let mut cursor = *high.get(table).unwrap_or(&0);
            loop {
                let rows = conn.read(|conn| {
                    let _hold = self.reads.hold("global_inserts");
                    let mut q = conn.prepare_cached(&format!(
                        "SELECT {} FROM {table} WHERE rowid>?1 ORDER BY rowid LIMIT {PAGE}",
                        columns(table)
                    ))?;
                    let rows = q.query_map([cursor], |r| meta(table, r))?;
                    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
                })?;
                if rows.is_empty() {
                    break;
                }
                self.reads.metadata(&rows);
                for row in rows {
                    self.observe_meta(conn, table, &row, &active)?;
                    cursor = row.rowid;
                }
                // Save rows needing refresh before advancing the insert cursor.
                high.insert(table.into(), cursor);
                self.save_scan(&high_key, &high)?;
            }
            let tail = conn.read(|conn| {
                let _hold = self.reads.hold("tail");
                let mut q = conn.prepare_cached(&format!(
                    "SELECT {} FROM {table} ORDER BY rowid DESC LIMIT {TAIL_ROWS}",
                    columns(table)
                ))?;
                let rows = q.query_map([], |r| meta(table, r))?;
                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            })?;
            self.reads.metadata(&tail);
            let keys: HashSet<_> = tail.iter().map(|m| m.key.as_str()).collect();
            for old in self
                .scan_state::<Vec<Meta>>(&format!("tail:{reference}:{table}"))?
                .unwrap_or_default()
            {
                if keys.contains(old.key.as_str()) {
                    continue;
                }
                match self.point_meta(conn, table, &old.key)? {
                    Some(row) => self.observe_meta(conn, table, &row, &active)?,
                    None => {
                        for reference in self.owners(&old.owner, &active)? {
                            self.dirty(&reference, table, &old.key)?;
                        }
                    }
                }
            }
            for row in &tail {
                self.observe_meta(conn, table, row, &active)?;
            }
            self.save_scan(&format!("tail:{reference}:{table}"), &tail)?;
        }
        let last_poll = last_poll
            .or(self.scan_state::<i64>(&poll_key)?)
            .unwrap_or(0);
        for (reference, _) in heads {
            let hot: Vec<(String,String,i64,i64)> = self.connection(|c| {
                let mut q = c.prepare("SELECT row_key,owner,hot,read_at FROM hb_scan_row WHERE ref=?1 AND table_name='message' AND hot=1 AND hot>0 UNION SELECT row_key,owner,hot,read_at FROM hb_scan_row WHERE ref=?1 AND table_name='message' AND hot=2 AND hot_until>=?2 UNION SELECT u.row_key,u.owner,u.hot,u.read_at FROM hb_scan_row a JOIN hb_scan_row u ON u.ref=a.ref AND u.owner=a.owner WHERE a.ref=?1 AND a.table_name='message' AND a.hot=1 AND a.hot>0 AND u.table_name='message' AND u.hot=2 AND u.hot>0")?;
                let rows = q.query_map(params![reference,now],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            })?;
            for (key, _owner, _kind, read_at) in hot {
                if let Some(row) = self.point_meta(conn, "message", &key)? {
                    self.remember(reference, "message", &row, None, false)?;
                    // Recheck the one-second window near the previous poll,
                    // including an update that shares the observed millisecond.
                    if row.updated >= last_poll.saturating_sub(1000)
                        && read_at > 0
                        && row.updated <= read_at
                    {
                        self.dirty(reference, "message", &key)?;
                    }
                } else {
                    self.dirty(reference, "message", &key)?;
                }
            }
            let parts: Vec<(String,i64)> = self.connection(|c| {
                let mut q = c.prepare("SELECT row_key,read_at FROM hb_scan_row WHERE ref=?1 AND table_name='part' AND hot=1 AND hot>0")?;
                let rows = q.query_map([reference],|r|Ok((r.get(0)?,r.get(1)?)))?;
                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            })?;
            for (key, read_at) in parts {
                if let Some(part) = self.point_meta(conn, "part", &key)? {
                    self.remember(reference, "part", &part, None, false)?;
                    if part.updated >= last_poll.saturating_sub(1000)
                        && part.updated <= read_at
                        && read_at > 0
                    {
                        self.dirty(reference, "part", &key)?;
                    }
                } else {
                    self.dirty(reference, "part", &key)?;
                }
            }
        }
        self.observe_todos(conn, heads)?;
        self.save_scan(&poll_key, &now)?;
        self.fast_generation
            .lock()
            .map_err(|_| "head_backup_observer_poisoned")?
            .insert(
                reference.clone(),
                Fence {
                    version,
                    heads: heads.to_vec(),
                    last_poll: now,
                    reconcile_needed,
                },
            );
        Ok(())
    }

    fn generation(&self) -> Result<i64> {
        let generation = self
            .scan_state::<i64>("census_sequence")?
            .unwrap_or(0)
            .checked_add(1)
            .ok_or("census_generation_overflow")?;
        self.save_scan("census_sequence", &generation)?;
        Ok(generation)
    }

    fn reconcile(
        &self,
        conn: &native::Reader,
        heads: &[(String, String)],
        _now: i64,
        mut budget: usize,
    ) -> Result<()> {
        let mut census = self.scan_state::<Census>("census")?;
        if census.as_ref().is_some_and(|c| {
            !heads.iter().any(|(r, _)| r == &c.reference) || c.native_stamp != conn.closed_stamp()
        }) {
            census = None;
        }
        let mut census = match census {
            Some(value) => value,
            None => {
                let after = self
                    .scan_state::<String>("rotation_after")?
                    .unwrap_or_default();
                let mut ordered = heads.to_vec();
                ordered.sort();
                let Some((reference, native)) = ordered
                    .iter()
                    .find(|(r, _)| r > &after)
                    .or_else(|| ordered.first())
                else {
                    return Ok(());
                };
                Census {
                    observation: self
                        .scan_state::<u64>(&format!("observation:{reference}"))?
                        .unwrap_or(0),
                    native_stamp: conn.closed_stamp(),
                    reference: reference.clone(),
                    sessions: self.closure(conn, reference, native)?,
                    session: 0,
                    table: 0,
                    position: Position::default(),
                    generation: self.generation()?,
                }
            }
        };
        while budget > 0 && census.session < census.sessions.len() {
            let table = scan::TABLES[census.table];
            let rows = self.page(
                conn,
                &census.sessions[census.session],
                table,
                &census.position,
                budget.min(PAGE),
            )?;
            if rows.is_empty() {
                census.position = Position::default();
                census.table += 1;
                if census.table == scan::TABLES.len() {
                    census.table = 0;
                    census.session += 1;
                }
                continue;
            }
            budget -= rows.len();
            self.remember_page(
                &census.reference,
                table,
                &rows,
                Some(census.generation),
                table == "session",
            )?;
            for row in rows {
                census.position = Position {
                    rowid: row.rowid,
                    created: row.created,
                    id: row.key.clone(),
                };
            }
        }
        if census.session == census.sessions.len() {
            conn.validate()?;
            self.connection(|c| {
                c.execute("INSERT OR IGNORE INTO hb_scan_dirty SELECT ref,table_name,row_key FROM hb_scan_row WHERE ref=?1 AND seen!=?2",params![census.reference,census.generation])?;
                c.execute("DELETE FROM hb_scan_state WHERE key='census'",[])?;
                Ok(())
            })?;
            self.save_scan("rotation_after", &census.reference)?;
            if self
                .scan_state::<u64>(&format!("observation:{}", census.reference))?
                .unwrap_or(0)
                == census.observation
            {
                self.reconciled(&census.reference)?;
            }
            if let Some(stamp) = conn.closed_stamp() {
                self.save_scan(&format!("closed_seen:{}", census.reference), &stamp)?;
            }
        } else {
            conn.validate()?;
            self.save_scan("census", &census)?;
        }
        Ok(())
    }

    pub(crate) fn reconcile_head(&self, reference: &str) -> Result<()> {
        let snapshot = Snapshot::open_short(&self.config)?;
        let root = self.resolve(&snapshot, reference)?.ok_or("unknown_ref")?;
        let generation = self.generation()?;
        for session in self.closure(&snapshot.conn, reference, &root.id)? {
            for table in scan::TABLES {
                let mut position = Position::default();
                loop {
                    let rows = self.page(&snapshot.conn, &session, table, &position, PAGE)?;
                    if rows.is_empty() {
                        break;
                    }
                    self.remember_page(
                        reference,
                        table,
                        &rows,
                        Some(generation),
                        table == "session",
                    )?;
                    for row in rows {
                        position = Position {
                            rowid: row.rowid,
                            created: row.created,
                            id: row.key.clone(),
                        };
                    }
                }
            }
        }
        if self
            .scan_state::<Census>("census")?
            .is_some_and(|c| c.reference == reference)
        {
            self.connection(|c| {
                c.execute("DELETE FROM hb_scan_state WHERE key='census'", [])?;
                Ok(())
            })?;
        }
        snapshot.conn.validate()?;
        self.connection(|c| {
            c.execute("INSERT OR IGNORE INTO hb_scan_dirty SELECT ref,table_name,row_key FROM hb_scan_row WHERE ref=?1 AND seen!=?2",params![reference,generation])?;
            Ok(())
        })?;
        self.reconciled(reference)
    }
}

impl Engine {
    fn todo_owners(&self, heads: &[(String, String)]) -> Result<HashMap<String, Vec<String>>> {
        let mut owners: HashMap<String, Vec<String>> = HashMap::new();
        self.connection(|c| {
            let mut q = c.prepare_cached("SELECT session FROM hb_scan_owner WHERE ref=?1")?;
            for (reference, _) in heads {
                let rows = q.query_map([reference], |r| r.get::<_, String>(0))?;
                for session in rows {
                    owners.entry(session?).or_default().push(reference.clone());
                }
            }
            Ok(())
        })?;
        Ok(owners)
    }

    fn todo_rows(
        &self,
        conn: &native::Reader,
        owners: &HashMap<String, Vec<String>>,
        indexed_only: bool,
        mut visit: impl FnMut(&[Meta]) -> Result<()>,
    ) -> Result<()> {
        if !indexed_only {
            let rows = conn.read(|conn| {
                let _hold = self.reads.hold("todo_global_metadata");
                let mut q = conn.prepare_cached(&format!(
                    "SELECT {} FROM todo ORDER BY session_id,position LIMIT {}",
                    columns("todo"),
                    TODO_SMALL_LIMIT + 1
                ))?;
                let rows = q.query_map([], |r| meta("todo", r))?;
                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            })?;
            self.reads.metadata(&rows);
            if rows.len() <= TODO_SMALL_LIMIT {
                return visit(&rows);
            }
        }
        let mut sessions: Vec<_> = owners.keys().collect();
        sessions.sort();
        for chunk in sessions.chunks(PAGE) {
            let marks = (0..chunk.len()).map(|_| "?").collect::<Vec<_>>().join(",");
            let sql = format!("SELECT {} FROM todo WHERE session_id IN ({marks}) AND (session_id,position)>(?,?) ORDER BY session_id,position LIMIT {PAGE}",columns("todo"));
            let mut after = (String::new(), i64::MIN);
            loop {
                let rows = conn.read(|conn| {
                    let _hold = self.reads.hold("todo_indexed_metadata");
                    let mut values: Vec<rusqlite::types::Value> = chunk
                        .iter()
                        .map(|s| rusqlite::types::Value::Text((*s).clone()))
                        .collect();
                    values.push(rusqlite::types::Value::Text(after.0.clone()));
                    values.push(rusqlite::types::Value::Integer(after.1));
                    let mut q = conn.prepare_cached(&sql)?;
                    let rows =
                        q.query_map(rusqlite::params_from_iter(values), |r| meta("todo", r))?;
                    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
                })?;
                if rows.is_empty() {
                    break;
                }
                self.reads.metadata(&rows);
                let last = rows.last().unwrap();
                let (_, position): (String, i64) = serde_json::from_str(&last.key)?;
                after = (last.owner.clone(), position);
                visit(&rows)?;
            }
        }
        Ok(())
    }

    fn observe_todos(&self, conn: &native::Reader, heads: &[(String, String)]) -> Result<()> {
        let owners = self.todo_owners(heads)?;
        let mut seen = HashSet::new();
        self.todo_rows(conn, &owners, false, |rows| {
            for row in rows {
                for reference in owners.get(&row.owner).into_iter().flatten() {
                    seen.insert((reference.clone(), row.key.clone()));
                    self.remember(reference, "todo", row, None, true)?;
                }
            }
            Ok(())
        })?;
        for (reference, _) in heads {
            let old: Vec<String> = self.connection(|c| {
                let mut q = c.prepare_cached(
                    "SELECT row_key FROM hb_scan_row WHERE ref=?1 AND table_name='todo'",
                )?;
                let rows = q.query_map([reference], |r| r.get(0))?;
                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            })?;
            for key in old {
                if !seen.contains(&(reference.clone(), key.clone())) {
                    self.dirty(reference, "todo", &key)?;
                }
            }
        }
        Ok(())
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn probe_owners(&self, heads: &[(String, String)]) -> Result<()> {
        let conn = self.change_connection()?;
        for (reference, native) in heads {
            self.closure(&conn, reference, native)?;
        }
        Ok(())
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn probe_todos(&self, heads: &[(String, String)], indexed: bool) -> Result<()> {
        let owners = self.todo_owners(heads)?;
        let conn = self.change_connection()?;
        self.todo_rows(&conn, &owners, indexed, |_| Ok(()))
    }
}

impl Engine {
    pub(crate) fn forget_observation(&self, reference: &str) -> Result<()> {
        self.fast_generation
            .lock()
            .map_err(|_| "head_backup_observer_poisoned")?
            .remove(reference);
        Ok(())
    }
}
