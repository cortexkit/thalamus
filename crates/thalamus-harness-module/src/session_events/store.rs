use super::{not_visible, Get, Notice, Refusal, Viewer};
use crate::{management::SessionScope, Error};
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension};
use serde_json::{json, Value};
use std::sync::Arc;
use subc_protocol::{scope::ScopeStamp, Principal};

pub(super) const MAX_AGE_MS: u64 = 7 * 24 * 60 * 60 * 1000;
pub(super) const MAX_BODIES: usize = 10_000;
/// The session-event store's chain, named so `--migration-chains` reports it.
pub(crate) const NAMESPACE: &str = "harness_events";
pub(crate) const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "
CREATE TABLE harness_event_body (
 event_key TEXT PRIMARY KEY, event_name TEXT NOT NULL, body TEXT NOT NULL,
 digest TEXT NOT NULL, session_ref TEXT NOT NULL, agent TEXT, scope TEXT,
 retained_at INTEGER NOT NULL, published_at INTEGER);
CREATE INDEX harness_event_age ON harness_event_body(retained_at);",
}];

pub struct Bodies(Arc<SqliteStore>);
impl Bodies {
    pub fn open(store: Arc<SqliteStore>) -> Result<Arc<Self>, Error> {
        if store.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
            return Err("harness_events_schema_ahead".into());
        }
        Ok(Arc::new(Self(store)))
    }
    pub(super) fn prune(&self, now: u64) -> Result<(), Error> {
        self.0.with_conn(|conn| {
            conn.execute("DELETE FROM harness_event_body WHERE retained_at < ?1", [now.saturating_sub(MAX_AGE_MS)])?;
            // The count bound removes only published bodies: an unpublished body is the
            // publisher's copy of record (`Publisher::enqueue`), so a burst during a bus
            // outage waits here until it goes out, or until it is too old to matter.
            conn.execute("DELETE FROM harness_event_body WHERE published_at IS NOT NULL AND event_key IN (SELECT event_key FROM harness_event_body ORDER BY retained_at DESC,rowid DESC LIMIT -1 OFFSET ?1)", [MAX_BODIES])?;
            Ok(())
        })?;
        Ok(())
    }
    /// Store `notice`'s body unless one with its key is stored already, and nothing else:
    /// no pruning, so queueing a notice costs one insert.
    pub(super) fn insert(&self, notice: &Notice, now: u64) -> Result<(), Error> {
        let scope = notice
            .scope
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        self.0.with_conn(|conn| {
            conn.execute("INSERT OR IGNORE INTO harness_event_body(event_key,event_name,body,digest,session_ref,agent,scope,retained_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)", params![notice.event_key, notice.event_name, notice.body, notice.digest, notice.session_ref, notice.agent, scope, now])?;
            Ok(())
        })?;
        Ok(())
    }
    pub(super) fn save(&self, notice: &Notice, now: u64) -> Result<Notice, Error> {
        self.insert(notice, now)?;
        self.prune(now)?;
        self.load(&notice.event_key)?
            .map(|(notice, _)| notice)
            .ok_or_else(|| "body_not_retained".into())
    }
    /// Remove an unpublished body that will never be published (a step hint older than
    /// one already sent), so a later read of the unpublished bodies doesn't queue it again.
    pub(super) fn forget(&self, key: &str) -> Result<(), Error> {
        self.0.with_conn(|conn| {
            conn.execute(
                "DELETE FROM harness_event_body WHERE event_key=?1 AND published_at IS NULL",
                [key],
            )?;
            Ok(())
        })?;
        Ok(())
    }
    fn load(&self, key: &str) -> Result<Option<(Notice, Option<u64>)>, Error> {
        let row = self.0.with_conn(|conn| conn.query_row("SELECT event_name,body,digest,session_ref,agent,scope,published_at FROM harness_event_body WHERE event_key=?1", [key], |r| Ok((
            r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, String>(3)?, r.get::<_, Option<String>>(4)?, r.get::<_, Option<String>>(5)?, r.get::<_, Option<u64>>(6)?
        ))).optional())?;
        row.map(
            |(event_name, body, digest, session_ref, agent, scope, published_at)| {
                Ok((
                    Notice {
                        event_key: key.into(),
                        event_name,
                        body,
                        digest,
                        session_ref,
                        agent,
                        scope: scope.map(|s| serde_json::from_str(&s)).transpose()?,
                    },
                    published_at,
                ))
            },
        )
        .transpose()
    }
    /// The oldest retained bodies with no recorded publish, at most `limit`, oldest first.
    /// A body is stored when its notice is queued, so one whose module stopped before
    /// publishing it is found here, as is one the memory queue had no room for and one
    /// the bus took but whose publish mark failed.
    pub(super) fn unpublished(&self, limit: usize) -> Result<Vec<Notice>, Error> {
        let keys = self.0.with_conn(|conn| {
            let mut statement = conn.prepare("SELECT event_key FROM harness_event_body WHERE published_at IS NULL ORDER BY retained_at, rowid LIMIT ?1")?;
            let keys = statement
                .query_map([limit], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(keys)
        })?;
        let mut notices = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some((notice, _)) = self.load(&key)? {
                notices.push(notice);
            }
        }
        Ok(notices)
    }
    pub(super) fn published(&self, key: &str, now: u64) -> Result<(), Error> {
        self.0.with_conn(|conn| {
            conn.execute("UPDATE harness_event_body SET published_at=COALESCE(published_at,?2) WHERE event_key=?1", params![key, now])?;
            Ok(())
        })?;
        Ok(())
    }
    pub(super) fn get(
        &self,
        request: &Get,
        caller: Viewer<'_>,
        now: u64,
    ) -> Result<Value, Refusal> {
        if request.version.is_some_and(|v| v != 1) {
            return Err(not_visible());
        }
        self.prune(now).map_err(|_| not_visible())?;
        let (notice, published_at) = self
            .load(&request.event_key)
            .map_err(|_| not_visible())?
            .ok_or_else(not_visible)?;
        if !visible_to(&notice, caller) {
            return Err(not_visible());
        }
        if request.event_name != notice.event_name {
            return Err(Refusal {
                code: "event_name_mismatch",
                message: format!(
                    "event_name mismatch: expected {}, got {}",
                    notice.event_name, request.event_name
                ),
            });
        }
        Ok(
            json!({"body":notice.body,"digest":notice.digest,"event_key":notice.event_key,"event_name":notice.event_name,"published_at":published_at}),
        )
    }
}

/// Visibility follows the core-authorized agent, not a flow's separate scope ref.
pub(super) fn visible_to(notice: &Notice, viewer: Viewer<'_>) -> bool {
    if !matches!(viewer.principal, Some(Principal::Reserved { .. })) {
        return false;
    }
    let Some(caller) = viewer.stamp else {
        return false;
    };
    if caller.owner
        != (Principal::Reserved {
            module_id: "prefrontal-core".into(),
        })
        || !caller.owner_authorized
    {
        return false;
    }
    let same_agent = notice.agent.as_ref().is_some_and(|agent| {
        !agent.is_empty() && caller.attributes.agent_id.as_ref() == Some(agent)
    });
    if let Some(flow) = &caller.attributes.flow_id {
        return !flow.is_empty() && same_agent;
    }
    same_agent
        || notice
            .scope
            .as_ref()
            .is_some_and(|scope| scope_matches(scope, caller))
}

pub(super) fn scope_matches(scope: &SessionScope, stamp: &ScopeStamp) -> bool {
    scope.owner == stamp.owner
        && scope.scope_ref == stamp.scope_ref
        && scope.epoch == stamp.scope_epoch
}
pub(crate) fn session_agent(
    scope: Option<&SessionScope>,
    stamp: Option<&ScopeStamp>,
) -> Option<String> {
    let (scope, stamp) = (scope?, stamp?);
    (scope_matches(scope, stamp)
        && stamp.owner_authorized
        && stamp.owner
            == (Principal::Reserved {
                module_id: "prefrontal-core".into(),
            }))
    .then(|| stamp.attributes.agent_id.clone())
    .flatten()
    .filter(|agent| !agent.is_empty())
}
