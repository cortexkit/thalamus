use super::{
    read_time, retry_delay, sql_time, DoorError, Resolution, Worker, CONFIRM_MS, LATE_RETRY_MS,
    MAX_BACKOFF_MS,
};
use crate::agent_streams::{
    door::{FragmentCapability, SpawnIdentity},
    refusals,
};
use cortexkit_store::SqliteStore;
use rusqlite::{params, Connection};
use std::collections::BTreeSet;

pub(super) fn available(tx: &Connection) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='harness_runner_fragment_delete')",
        [],
        |row| row.get(0),
    )
}

pub(super) fn owe(tx: &Connection, session: &str, lifetime: &str) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE harness_runner_fragment_delete SET linked=0
         WHERE session_ref=?1 AND lifetime<>?2 AND linked=1",
        params![session, lifetime],
    )?;
    tx.execute(
        "INSERT INTO harness_runner_fragment_delete
             (container, lifetime, session_ref, owner_container, eligible, agent_id, due_at_ms)
         SELECT active_container, ?2, session_ref, active_container, confirmed, agent_id, due_at_ms
             FROM harness_runner_stream_discard WHERE session_ref=?1 AND active_container IS NOT NULL
         UNION ALL
         SELECT legacy_container, ?2, session_ref, active_container, confirmed, agent_id, due_at_ms
             FROM harness_runner_stream_discard WHERE session_ref=?1 AND legacy_container IS NOT NULL
             AND legacy_container<>active_container
         ON CONFLICT(container,lifetime) DO NOTHING",
        params![session, lifetime],
    )?;
    Ok(())
}

pub(super) fn detach(
    tx: &Connection,
    session: &str,
    active: Option<&str>,
    legacy: Option<&str>,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE harness_runner_fragment_delete SET linked=0
         WHERE session_ref=?1 AND linked=1 AND container IS NOT ?2 AND container IS NOT ?3",
        params![session, active, legacy],
    )?;
    Ok(())
}

pub(super) fn not_ours(tx: &Connection, session: &str) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM harness_runner_fragment_delete WHERE session_ref=?1 AND linked=1",
        [session],
    )?;
    Ok(())
}

pub(super) fn confirm_ours(tx: &Connection, session: &str) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE harness_runner_fragment_delete SET eligible=1
         WHERE session_ref=?1 AND linked=1 AND agent_id='' AND eligible=0",
        [session],
    )?;
    Ok(())
}

pub(super) fn confirm_agent(tx: &Connection, session: &str, agent: &str) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE harness_runner_fragment_delete SET eligible=1
         WHERE session_ref=?1 AND linked=1 AND agent_id=?2 AND eligible=0",
        params![session, agent],
    )?;
    Ok(())
}

#[derive(Default)]
pub(super) struct Refusals {
    engram: Option<SpawnIdentity>,
    keys: BTreeSet<(String, String)>,
}

impl Refusals {
    fn for_engram(&mut self, engram: &SpawnIdentity) -> &mut BTreeSet<(String, String)> {
        if self.engram.as_ref() != Some(engram) {
            self.engram = Some(engram.clone());
            self.keys.clear();
        }
        &mut self.keys
    }
}

struct Debt {
    key: (String, String),
    owner_container: String,
    eligible: bool,
    agent: String,
    first_deleted_at: Option<u64>,
    due: u64,
    failures: u32,
}

impl Debt {
    fn next(
        store: &SqliteStore,
        linked: Option<(&str, &str)>,
        refused: &BTreeSet<(String, String)>,
    ) -> Result<Option<Self>, crate::Error> {
        let (session, container) = linked.unzip();
        Ok(store.with_read(|conn| {
            let mut query = conn.prepare_cached(
                "SELECT f.container, f.lifetime, f.owner_container, f.eligible, f.agent_id,
                        f.due_at_ms, f.failures, f.first_deleted_at_ms
                 FROM harness_runner_fragment_delete f
                 WHERE (?1 IS NOT NULL AND f.session_ref=?1 AND f.container=?2 AND f.linked=1)
                    OR (?1 IS NULL AND (f.linked=0 OR NOT EXISTS (
                        SELECT 1 FROM harness_runner_stream_discard d
                        WHERE d.session_ref=f.session_ref
                          AND (d.active_container=f.container OR d.legacy_container=f.container))))
                 ORDER BY f.due_at_ms, f.container, f.lifetime",
            )?;
            let mut rows = query.query(params![session, container])?;
            while let Some(row) = rows.next()? {
                let key = (row.get(0)?, row.get(1)?);
                if !refused.contains(&key) {
                    return Ok(Some(Self {
                        key,
                        owner_container: row.get(2)?,
                        eligible: row.get(3)?,
                        agent: row.get(4)?,
                        due: read_time(row, 5)?.expect("fragment delete due time is not null"),
                        failures: row.get(6)?,
                        first_deleted_at: read_time(row, 7)?,
                    }));
                }
            }
            Ok(None)
        })?)
    }

    fn remove(&self, store: &SqliteStore) -> Result<(), crate::Error> {
        Ok(store.with_conn_fenced(|tx| {
            tx.execute(
                "DELETE FROM harness_runner_fragment_delete WHERE container=?1 AND lifetime=?2",
                params![self.key.0, self.key.1],
            )?;
            Ok(())
        })?)
    }

    fn confirm(&mut self, store: &SqliteStore) -> Result<bool, crate::Error> {
        // A returning chat can clear an unconfirmed candidate while the lookup is in flight.
        self.eligible = store.with_conn_fenced(|tx| {
            let changed = tx.execute(
                "UPDATE harness_runner_fragment_delete SET eligible=1 WHERE container=?1 AND lifetime=?2",
                params![self.key.0, self.key.1],
            )?;
            Ok(changed != 0)
        })?;
        Ok(self.eligible)
    }

    fn retry(self, worker: &Worker, error: &DoorError) -> Result<u64, crate::Error> {
        let failures = self.failures.saturating_add(1);
        let mut delay = retry_delay(failures, false).unwrap_or(if self.agent.is_empty() {
            MAX_BACKOFF_MS
        } else {
            LATE_RETRY_MS
        });
        if error.code == refusals::RESTORE_RECOVERY_PENDING {
            delay = delay.max(refusals::RESTORE_RETRY_MS);
        }
        let due = (worker.clock)().saturating_add(delay);
        self.schedule(&worker.store, due, failures, self.first_deleted_at)?;
        tracing::info!(target: "agent_streams", code = super::super::door::fragment_error_code(&error.code), delay,
            "fragment deletion will retry");
        Ok(due)
    }

    fn schedule(
        &self,
        store: &SqliteStore,
        due: u64,
        failures: u32,
        first_deleted_at: Option<u64>,
    ) -> Result<(), crate::Error> {
        Ok(store.with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_runner_fragment_delete
                 SET due_at_ms=?3, failures=?4, first_deleted_at_ms=?5
                 WHERE container=?1 AND lifetime=?2",
                params![
                    self.key.0,
                    self.key.1,
                    sql_time(due),
                    failures,
                    first_deleted_at.map(sql_time)
                ],
            )?;
            Ok(())
        })?)
    }
}

impl Worker {
    pub(super) fn fragment_precedes_discard(
        &self,
        session: &str,
        container: &str,
    ) -> Result<bool, crate::Error> {
        let capability = self.door.fragment_capability();
        // A debt or a capable Engram can appear while we wait for the part-discard lock.
        Ok(capability != FragmentCapability::Absent
            && self
                .fragment_debt(&capability, Some((session, container)))?
                .is_some())
    }

    fn fragment_debt(
        &self,
        capability: &FragmentCapability,
        linked: Option<(&str, &str)>,
    ) -> Result<Option<Debt>, crate::Error> {
        let mut refused = self
            .fragment_refusals
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let keys = match capability {
            FragmentCapability::Provided(engram) => refused.for_engram(engram),
            _ => &mut refused.keys,
        };
        Debt::next(&self.store, linked, keys)
    }

    /// Return the wall-clock time when this container may be tried again. Older Engram builds
    /// can still discard a stream, but only a capable build can acknowledge the deletion.
    pub(super) async fn before_discard(
        &self,
        session: &str,
        container: &str,
    ) -> Result<Option<u64>, crate::Error> {
        loop {
            let capability = self.door.fragment_capability();
            if capability == FragmentCapability::Absent {
                return Ok(None);
            }
            let Some(debt) = self.fragment_debt(&capability, Some((session, container)))? else {
                return Ok(None);
            };
            if let Some(due) = self.send_fragment(debt, capability).await? {
                return Ok(Some(due));
            }
        }
    }

    pub(super) async fn one_fragment(&self) -> Result<Option<u64>, crate::Error> {
        let capability = self.door.fragment_capability();
        if capability == FragmentCapability::Absent {
            return Ok(None);
        }
        let Some(debt) = self.fragment_debt(&capability, None)? else {
            return Ok(None);
        };
        let now = (self.clock)();
        if debt.due > now {
            return Ok(Some(debt.due - now));
        }
        self.send_fragment(debt, capability).await?;
        Ok(Some(0))
    }

    async fn send_fragment(
        &self,
        mut debt: Debt,
        capability: FragmentCapability,
    ) -> Result<Option<u64>, crate::Error> {
        if debt.due > (self.clock)() {
            return Ok(Some(debt.due));
        }
        let FragmentCapability::Provided(engram) = capability else {
            let error = DoorError::new("unavailable", "Engram's capabilities are not known yet");
            return Ok(Some(debt.retry(self, &error)?));
        };
        if !debt.eligible {
            // An older runner may finish the discard without recording ownership in this table.
            if debt.agent.is_empty() {
                match self.owns_container(&debt.owner_container).await {
                    Ok(true) => {
                        if !debt.confirm(&self.store)? {
                            return Ok(None);
                        }
                    }
                    Ok(false) => {
                        debt.remove(&self.store)?;
                        return Ok(None);
                    }
                    Err(error) => return Ok(Some(debt.retry(self, &error)?)),
                }
            } else {
                match self.resolver.resolve(&debt.agent).await {
                    Ok(Resolution::Deleted) => {
                        let now = (self.clock)();
                        let first = debt.first_deleted_at.unwrap_or(now);
                        let due = first.saturating_add(CONFIRM_MS);
                        if now < due {
                            debt.schedule(&self.store, due, 0, Some(first))?;
                            return Ok(Some(due));
                        }
                        if !debt.confirm(&self.store)? {
                            return Ok(None);
                        }
                    }
                    Ok(Resolution::Live | Resolution::Archived | Resolution::Merged) => {
                        debt.remove(&self.store)?;
                        return Ok(None);
                    }
                    outcome => {
                        debt.first_deleted_at = None;
                        let error = outcome.err().unwrap_or_else(|| {
                            DoorError::new("unknown", "Entorhinal did not resolve the agent")
                        });
                        return Ok(Some(debt.retry(self, &error)?));
                    }
                }
            }
        }
        if self.door.fragment_capability() != FragmentCapability::Provided(engram.clone()) {
            let error = DoorError::new("unavailable", "Engram changed before fragment deletion");
            return Ok(Some(debt.retry(self, &error)?));
        }
        match self
            .door
            .fragment_delete(&engram, &debt.key.0, &debt.key.1)
            .await
        {
            Ok(()) => debt.remove(&self.store)?,
            Err(error) if matches!(error.code.as_str(), "invalid_request" | "caller_forbidden") => {
                self.fragment_refusals
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .for_engram(&engram)
                    .insert(debt.key.clone());
                tracing::warn!(target: "agent_streams", code = super::super::door::fragment_error_code(&error.code),
                    "fragment deletion refused; will try on Engram's next start");
            }
            Err(error) => return Ok(Some(debt.retry(self, &error)?)),
        }
        Ok(None)
    }
}
