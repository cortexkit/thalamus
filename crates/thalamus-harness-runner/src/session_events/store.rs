use super::{not_visible, Get, Notice, Refusal, Viewer, TURN_EVENTS};
use crate::sqlite_integer::{read_optional_u64, sql_i64};
use crate::{management::SessionScope, Error};
use cortexkit_bus_naming::may_fetch_event_body;
use cortexkit_store::SqliteStore;
use rusqlite::{params, OptionalExtension};
use serde_json::{json, Value};
use std::{collections::HashSet, sync::Arc};
use subc_protocol::{scope::ScopeStamp, Principal};

pub(super) const MAX_AGE_MS: u64 = 7 * 24 * 60 * 60 * 1000;
pub(super) const MAX_BODIES: usize = 10_000;
/// How long an event waits to be sent. It says what has just happened, and a flow that starts
/// at the end of a turn must not start for the turns of last week, as it would after a time
/// without a bus or when something that held the queue back is repaired.
pub(super) const SEND_WITHIN_MS: u64 = 24 * 60 * 60 * 1000;
pub struct Bodies(Arc<SqliteStore>);
impl Bodies {
    pub fn open(store: Arc<SqliteStore>) -> Result<Arc<Self>, Error> {
        crate::store_schema::migrate_main(&store)?;
        Ok(Arc::new(Self(store)))
    }
    /// Delete the bodies whose time is over, and answer the keys of those that were never sent.
    pub(super) fn prune(&self, now: u64) -> Result<HashSet<String>, Error> {
        let unsent = self.0.with_conn_fenced(|conn| {
            let unsent = conn
                .prepare("DELETE FROM harness_event_body WHERE published_at IS NULL AND retained_at < ?1 RETURNING event_key")?
                .query_map([sql_i64(now.saturating_sub(SEND_WITHIN_MS))?], |row| row.get(0))?
                .collect::<rusqlite::Result<HashSet<String>>>()?;
            // The other bounds leave the publisher's only copy of an unsent notice intact.
            conn.execute("DELETE FROM harness_event_body WHERE published_at IS NOT NULL AND retained_at < ?1", [sql_i64(now.saturating_sub(MAX_AGE_MS))?])?;
            conn.execute("DELETE FROM harness_event_body WHERE published_at IS NOT NULL AND event_key IN (SELECT event_key FROM harness_event_body ORDER BY retained_at DESC,rowid DESC LIMIT -1 OFFSET ?1)", [sql_i64(MAX_BODIES)?])?;
            Ok(unsent)
        })?;
        if !unsent.is_empty() {
            tracing::warn!(target: "session_events", events = unsent.len(), "events that waited longer than a day were dropped");
        }
        Ok(unsent)
    }
    /// Store `notice`'s body unless one with its key is stored already, and nothing else:
    /// no pruning, so queueing a notice costs one insert.
    pub(super) fn insert(&self, notice: &Notice, now: u64) -> Result<(), Error> {
        self.0
            .with_conn_fenced(|conn| insert_body(conn, notice, now))?;
        Ok(())
    }
    /// Whether these bodies live in `store`, so a write on `store` can store them in its
    /// own transaction ([`super::Publisher::stage`]).
    pub(crate) fn stored_in(&self, store: &Arc<SqliteStore>) -> bool {
        Arc::ptr_eq(&self.0, store)
    }
    pub(super) fn store(&self) -> &SqliteStore {
        &self.0
    }
    /// The body stored under `notice`'s key, storing `notice` first when there is none. The
    /// write that raised a notice usually stored it already, so reading first keeps each
    /// publish from waiting for the store's single writer. `None` when it has waited too long
    /// to go out.
    pub fn save(&self, notice: &Notice, now: u64) -> Result<Option<Notice>, Error> {
        let since = now.saturating_sub(SEND_WITHIN_MS);
        let mut stored = match self.load(&notice.event_key, 0)? {
            Some((stored, _)) => {
                if self.load(&notice.event_key, since)?.is_none() {
                    return Ok(None);
                }
                stored
            }
            None => {
                self.insert(notice, now)?;
                self.load(&notice.event_key, 0)?
                    .ok_or("body_not_retained")?
                    .0
            }
        };
        // The event log, which a stored body's run is read from, can be erased meanwhile. After
        // that a key can come again, so only the same event names the run.
        if notice.run_id.is_some() && notice.digest == stored.digest {
            stored.run_id.clone_from(&notice.run_id);
        }
        Ok(Some(stored))
    }
    /// Remove an unpublished body that will never be published (a step hint older than
    /// one already sent), so a later read of the unpublished bodies doesn't queue it again.
    pub(super) fn forget(&self, key: &str) -> Result<(), Error> {
        self.0.with_conn_fenced(|conn| {
            conn.execute(
                "DELETE FROM harness_event_body WHERE event_key=?1 AND published_at IS NULL",
                [key],
            )?;
            Ok(())
        })?;
        Ok(())
    }
    fn load(&self, key: &str, retained_since: u64) -> Result<Option<(Notice, Option<u64>)>, Error> {
        let row = self.0.with_read(|conn| conn.query_row("SELECT event_name,body,digest,session_ref,agent,scope,published_at FROM harness_event_body WHERE event_key=?1 AND retained_at>=?2", params![key, sql_i64(retained_since)?], |r| Ok((
            r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, String>(3)?, r.get::<_, Option<String>>(4)?, r.get::<_, Option<String>>(5)?, read_optional_u64(r, 6)?
        ))).optional())?;
        let run_id = match &row {
            Some((name, body, _, session_ref, ..)) if TURN_EVENTS.contains(&name.as_str()) => self
                .0
                .with_read(|conn| crate::runner::turn_events::run_of(conn, session_ref, body))?,
            _ => None,
        };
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
                        run_id,
                    },
                    published_at,
                ))
            },
        )
        .transpose()
    }
    /// The first retained bodies with no recorded publish, at most `limit`, in the order
    /// they were stored. That order is the rowid's: `retained_at` is the wall clock, which
    /// can be set back between two writes, and a turn's end sent after the next turn's
    /// start shows a working chat as idle.
    /// A body is stored when its notice is queued, so one whose module stopped before
    /// publishing it is found here, as is one the memory queue had no room for and one
    /// the bus took but whose publish mark failed.
    pub(super) fn unpublished(&self, limit: usize) -> Result<Vec<Notice>, Error> {
        let keys = self.0.with_read(|conn| {
            let mut statement = conn.prepare("SELECT event_key FROM harness_event_body WHERE published_at IS NULL ORDER BY rowid LIMIT ?1")?;
            let keys = statement
                .query_map([sql_i64(limit)?], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(keys)
        })?;
        let mut notices = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some((notice, _)) = self.load(&key, 0)? {
                notices.push(notice);
            }
        }
        Ok(notices)
    }
    pub(super) fn published(&self, key: &str, now: u64) -> Result<(), Error> {
        self.0.with_conn_fenced(|conn| {
            conn.execute("UPDATE harness_event_body SET published_at=COALESCE(published_at,?2) WHERE event_key=?1", params![key, sql_i64(now)?])?;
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
            return Err(not_visible("unsupported_version"));
        }
        let (notice, published_at) = self
            .load(&request.event_key, now.saturating_sub(MAX_AGE_MS))
            .map_err(|_| not_visible("store_read_failed"))?
            .ok_or_else(|| not_visible("unknown_or_expired_key"))?;
        if !visible_to(&notice, caller) && !visible_to_module(&notice, caller.principal) {
            let reason = match caller.principal {
                None => "no_principal",
                Some(Principal::Reserved { .. }) => "not_a_listed_reader",
                Some(_) => "principal_not_reserved",
            };
            return Err(not_visible(reason));
        }
        if request.event_name != notice.event_name {
            return Err(Refusal {
                code: "event_name_mismatch",
                message: format!(
                    "event_name mismatch: expected {}, got {}",
                    notice.event_name, request.event_name
                ),
                reason: "wrong_event_name",
            });
        }
        Ok(
            json!({"body":notice.body,"digest":notice.digest,"event_key":notice.event_key,"event_name":notice.event_name,"published_at":published_at}),
        )
    }
}

/// Store `notice`'s body on `conn`, inside whatever transaction `conn` has open, unless one
/// with its key is stored already.
pub(super) fn insert_body(
    conn: &rusqlite::Connection,
    notice: &Notice,
    now: u64,
) -> rusqlite::Result<()> {
    let scope = notice
        .scope
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    conn.execute("INSERT OR IGNORE INTO harness_event_body(event_key,event_name,body,digest,session_ref,agent,scope,retained_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)", params![notice.event_key, notice.event_name, notice.body, notice.digest, notice.session_ref, notice.agent, scope, sql_i64(now)?])?;
    Ok(())
}

fn visible_to_module(notice: &Notice, principal: Option<&Principal>) -> bool {
    let Some(Principal::Reserved { module_id }) = principal else {
        return false;
    };
    // The bus qualifies subjects with an account at publish time. The reader table is
    // account-relative, so any valid account lets us reuse the same subject builder.
    notice.subject("event_fetch").is_ok_and(|subject| {
        subject
            .splitn(3, '.')
            .nth(2)
            .is_some_and(|relative| may_fetch_event_body(module_id, relative))
    })
}

/// Visibility follows the core-authorized agent, not a flow's separate scope ref.
pub(super) fn visible_to(notice: &Notice, viewer: Viewer<'_>) -> bool {
    if !matches!(viewer.principal, Some(Principal::Reserved { .. })) {
        return false;
    }
    let Some(caller) = viewer.stamp else {
        return false;
    };
    if !crate::module_identity::is_prefrontal(&caller.owner) || !caller.owner_authorized {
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
    crate::module_identity::same_principal(&scope.owner, &stamp.owner)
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
        && crate::module_identity::is_prefrontal(&stamp.owner))
    .then(|| stamp.attributes.agent_id.clone())
    .flatten()
    .filter(|agent| !agent.is_empty())
}
