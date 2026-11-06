//! Where a session's compaction state is kept between steps and across restarts: its
//! views, its notice outbox, its Setup status and its latest model requests, plus the
//! highest history version it ever served.
//!
//! This state lives in tables of its own, not in the session record: a view can be
//! several megabytes, and the session record is rewritten on every update. The views
//! have a row of their own (`runner_compaction_session`), apart from the outbox, the
//! Setup status and the requests (`runner_compaction_progress`): those change at nearly
//! every step and notice, the views only when the provider hands one over, and SQLite
//! rewrites a whole row when any of its columns changes. Each part is written only when
//! an operation changed it ([`CompactionStore::save`]).
//!
//! Builds before `runner_compaction_progress` kept the outbox and the Setup status in the
//! views' row and the requests inside the views; a session's first save moves them to
//! the new table, and the old columns are never written again. So a build rolled back
//! to sees each session's notice and Setup state as of that move: it may send notice
//! sequence numbers the provider already handled, which the provider ignores until the
//! sequence passes them or a Setup restarts it.
//!
//! The numbers a session's parts were given are kept too, so a reply's output references
//! resolve to the part the model was shown under a number when the reply was written. A
//! revert can give a removed part's number to a new part, so each number keeps every
//! part it was given, with when it was first shown for that part.
//!
//! The history-version floor is in a separate table that erasing a session's
//! compaction state never touches: a session id must never serve a history version it
//! served before, even after its data is discarded and the session is moved to this
//! runner again under the same id (a session move re-imports it from its harness's own
//! store), or apps holding its old pages would keep stale message numbers.

use std::sync::Arc;

use cortexkit_role_compaction::view::AppliedView;
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension};

use super::notices::Outbox;
use super::session::timing::span;
use super::views::{Rendered, Views};

/// The chains `--migration-chains` reports, so the deploy check sees these tables.
pub(crate) const NAMESPACE: &str = "runner_compaction_session";
pub(crate) const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "
CREATE TABLE runner_compaction_session (
    session_ref TEXT PRIMARY KEY NOT NULL,
    views TEXT NOT NULL,
    outbox TEXT NOT NULL,
    setup TEXT NOT NULL
);",
}];
/// The parts of a session's compaction state that change at nearly every step and
/// notice, apart from its views (see the module notes). Not `runner_compaction_state`:
/// stores an earlier compaction engine wrote may still hold a table of that name, which
/// `crate::high_water::runner_state` repairs.
pub(crate) const PROGRESS_NAMESPACE: &str = "runner_compaction_progress";
pub(crate) const PROGRESS_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "
CREATE TABLE runner_compaction_progress (
    session_ref TEXT PRIMARY KEY NOT NULL,
    outbox TEXT NOT NULL,
    setup TEXT NOT NULL,
    requests TEXT NOT NULL
);",
}];
pub(crate) const NUMBERS_NAMESPACE: &str = "runner_part_numbers";
pub(crate) const NUMBERS_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "
CREATE TABLE runner_part_number (
    session_ref TEXT NOT NULL,
    number INTEGER NOT NULL,
    since_ms INTEGER NOT NULL,
    mid TEXT NOT NULL,
    part TEXT NOT NULL,
    PRIMARY KEY(session_ref, number, since_ms)
) WITHOUT ROWID;
CREATE INDEX runner_part_number_mid ON runner_part_number(session_ref, mid);",
}];
/// The view each reply was produced under (`Views::generated_under`), one row per
/// reply. A step reads and writes only the replies it maps, so a session's attributions
/// growing with every turn doesn't grow what each turn loads and saves.
pub(crate) const REPLY_VIEW_NAMESPACE: &str = "runner_reply_view";
pub(crate) const REPLY_VIEW_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "
CREATE TABLE runner_reply_view (
    session_ref TEXT NOT NULL,
    mid TEXT NOT NULL,
    view TEXT NOT NULL,
    PRIMARY KEY(session_ref, mid)
) WITHOUT ROWID;",
}];
pub(crate) const FLOOR_NAMESPACE: &str = "runner_history_floor";
pub(crate) const FLOOR_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "
CREATE TABLE runner_history_floor (
    session_ref TEXT PRIMARY KEY NOT NULL,
    history_version INTEGER NOT NULL
);",
}];

/// A session's compaction state as stored.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Stored {
    pub views: Views,
    /// The session's latest model requests, oldest first: when each was rendered and
    /// under which view. The host stamps a request's reply only after the request is
    /// rendered, so a reply belongs to the latest request rendered before it.
    pub requests: Vec<Rendered>,
    pub outbox: Outbox,
    pub setup: SetupState,
}

/// A session's state loaded to be changed, with what the store held when it was loaded
/// or last saved: [`CompactionStore::save`] writes only the parts that differ from that.
#[derive(Debug)]
pub struct Loaded {
    stored: Stored,
    /// The views the store holds; the empty views when it holds none.
    saved_views: Views,
    /// What `runner_compaction_progress` holds of the session; `None` while only an older
    /// build's row holds its outbox and Setup status, which the next save moves there.
    saved_state: Option<State>,
}

impl std::ops::Deref for Loaded {
    type Target = Stored;
    fn deref(&self) -> &Stored {
        &self.stored
    }
}

impl std::ops::DerefMut for Loaded {
    fn deref_mut(&mut self) -> &mut Stored {
        &mut self.stored
    }
}

/// The members of [`Stored`] that `runner_compaction_progress` holds.
#[derive(Clone, Debug, Default, PartialEq)]
struct State {
    outbox: Outbox,
    setup: SetupState,
    requests: Vec<Rendered>,
}

impl State {
    fn of(stored: &Stored) -> Self {
        Self {
            outbox: stored.outbox.clone(),
            setup: stored.setup.clone(),
            requests: stored.requests.clone(),
        }
    }

    fn holds(&self, stored: &Stored) -> bool {
        self.outbox == stored.outbox
            && self.setup == stored.setup
            && self.requests == stored.requests
    }
}

/// Whether the provider manages the session.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SetupState {
    /// Setup was answered `ready`, and the provider hasn't said since that it lost the
    /// session.
    #[serde(default)]
    pub ready: bool,
    /// When the last Setup failed or was refused, so the next one waits for the next
    /// step instead of being sent in a loop.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_at_ms: Option<u64>,
}

pub struct CompactionStore(Arc<SqliteStore>);

impl CompactionStore {
    pub fn open(store: Arc<SqliteStore>) -> Result<Self, crate::Error> {
        if store.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
            return Err("runner_compaction_session_schema_ahead".into());
        }
        if store
            .migrate(FLOOR_NAMESPACE, FLOOR_MIGRATIONS)?
            .store_ahead()
        {
            return Err("runner_history_floor_schema_ahead".into());
        }
        if store
            .migrate(NUMBERS_NAMESPACE, NUMBERS_MIGRATIONS)?
            .store_ahead()
        {
            return Err("runner_part_numbers_schema_ahead".into());
        }
        if store
            .migrate(REPLY_VIEW_NAMESPACE, REPLY_VIEW_MIGRATIONS)?
            .store_ahead()
        {
            return Err("runner_reply_view_schema_ahead".into());
        }
        if store
            .migrate(PROGRESS_NAMESPACE, PROGRESS_MIGRATIONS)?
            .store_ahead()
        {
            return Err("runner_compaction_progress_schema_ahead".into());
        }
        Ok(Self(store))
    }

    /// The session's stored state, or the empty state when it has none.
    pub fn load(&self, session_ref: &str) -> Result<Stored, crate::Error> {
        Ok(self.fetch(session_ref)?.0)
    }

    /// [`Self::load`], kept with what the store holds, so that [`Self::save`] writes only
    /// what an operation changed.
    pub fn load_to_change(&self, session_ref: &str) -> Result<Loaded, crate::Error> {
        let (stored, state_stored) = self.fetch(session_ref)?;
        Ok(Loaded {
            saved_views: stored.views.clone(),
            saved_state: state_stored.then(|| State::of(&stored)),
            stored,
        })
    }

    /// The session's state, and whether `runner_compaction_progress` describes it: false
    /// while an older build's row still holds its outbox and Setup status.
    fn fetch(&self, session_ref: &str) -> Result<(Stored, bool), crate::Error> {
        type Columns = [Option<String>; 6];
        // One statement, so both rows are read as one write left them.
        let columns: Columns = self.0.with_read(|conn| {
            conn.query_row(
                "SELECT v.views, v.outbox, v.setup, s.outbox, s.setup, s.requests \
                 FROM (SELECT ?1 AS session_ref) AS k \
                 LEFT JOIN runner_compaction_session v ON v.session_ref=k.session_ref \
                 LEFT JOIN runner_compaction_progress s ON s.session_ref=k.session_ref",
                params![session_ref],
                |row| {
                    Ok([
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                    ])
                },
            )
        })?;
        let [views, old_outbox, old_setup, outbox, setup, requests] = columns;
        let mut views: Views = match views {
            Some(views) => serde_json::from_str(&views)?,
            None => Views::default(),
        };
        let old_requests = std::mem::take(&mut views.legacy_requests);
        if let (Some(outbox), Some(setup), Some(requests)) = (outbox, setup, requests) {
            let stored = Stored {
                views,
                requests: serde_json::from_str(&requests)?,
                outbox: serde_json::from_str(&outbox)?,
                setup: serde_json::from_str(&setup)?,
            };
            return Ok((stored, true));
        }
        match (old_outbox, old_setup) {
            (Some(outbox), Some(setup)) => {
                let stored = Stored {
                    views,
                    requests: old_requests,
                    outbox: serde_json::from_str(&outbox)?,
                    setup: serde_json::from_str(&setup)?,
                };
                Ok((stored, false))
            }
            // A session with no state at all: its empty state is what the store holds.
            _ => Ok((Stored::default(), true)),
        }
    }

    /// Write the parts of `loaded` that changed since it was loaded or last saved, in one
    /// transaction: the views' row only when the views changed, and the progress row when
    /// the outbox, the Setup status or the requests did, or when an older build's row
    /// still holds them. Saving a state that didn't change writes nothing.
    pub fn save(&self, session_ref: &str, loaded: &mut Loaded) -> Result<(), crate::Error> {
        self.save_with_numbers(session_ref, loaded, 0, &[])
    }

    /// [`Self::save`], and in the same transaction [`Self::record_numbers`] of `numbers`,
    /// shown at `at_ms`. Writes nothing when neither the state nor the numbers hold
    /// anything to write.
    pub fn save_with_numbers(
        &self,
        session_ref: &str,
        loaded: &mut Loaded,
        at_ms: u64,
        numbers: &[(u64, String, String)],
    ) -> Result<(), crate::Error> {
        let views_changed = loaded.stored.views != loaded.saved_views;
        let state_changed = loaded
            .saved_state
            .as_ref()
            .is_none_or(|saved| !saved.holds(&loaded.stored));
        if !views_changed && !state_changed && numbers.is_empty() {
            return Ok(());
        }
        self.write(
            session_ref,
            views_changed.then_some(&loaded.stored.views),
            state_changed.then_some(&loaded.stored),
            at_ms,
            numbers,
        )?;
        if views_changed {
            loaded.saved_views = loaded.stored.views.clone();
        }
        if state_changed {
            loaded.saved_state = Some(State::of(&loaded.stored));
        }
        Ok(())
    }

    /// Store `stored` whole, whatever the store held: for tests that start from a given
    /// state.
    #[cfg(test)]
    pub fn put(&self, session_ref: &str, stored: &Stored) -> Result<(), crate::Error> {
        self.write(session_ref, Some(&stored.views), Some(stored), 0, &[])
    }

    /// Write `views` to the views' row, the outbox, Setup status and requests of `state`
    /// to the progress row, each when given, and `numbers` shown at `at_ms`
    /// ([`Self::record_numbers`]), in one transaction.
    fn write(
        &self,
        session_ref: &str,
        views: Option<&Views>,
        state: Option<&Stored>,
        at_ms: u64,
        numbers: &[(u64, String, String)],
    ) -> Result<(), crate::Error> {
        let views = views.map(serde_json::to_string).transpose()?;
        let state = state
            .map(|stored| {
                Ok::<_, serde_json::Error>((
                    serde_json::to_string(&stored.outbox)?,
                    serde_json::to_string(&stored.setup)?,
                    serde_json::to_string(&stored.requests)?,
                ))
            })
            .transpose()?;
        // The views' row keeps the outbox and Setup columns older builds read, never
        // written again (see the module notes). A row this build adds holds the empty
        // outbox and an unanswered Setup there, so an older build calls Setup first.
        let empty_outbox = serde_json::to_string(&Outbox::default())?;
        let empty_setup = serde_json::to_string(&SetupState::default())?;
        let waiting = span("store/wait");
        self.0.with_conn(|conn| {
            drop(waiting);
            let tx = conn.unchecked_transaction()?;
            insert_numbers(&tx, session_ref, at_ms, numbers)?;
            if let Some(views) = &views {
                tx.execute(
                    "INSERT INTO runner_compaction_session(session_ref,views,outbox,setup) VALUES(?1,?2,?3,?4) \
                     ON CONFLICT(session_ref) DO UPDATE SET views=excluded.views",
                    params![session_ref, views, empty_outbox, empty_setup],
                )?;
            }
            if let Some((outbox, setup, requests)) = &state {
                tx.execute(
                    "INSERT INTO runner_compaction_progress(session_ref,outbox,setup,requests) VALUES(?1,?2,?3,?4) \
                     ON CONFLICT(session_ref) DO UPDATE SET \
                     outbox=excluded.outbox,setup=excluded.setup,requests=excluded.requests",
                    params![session_ref, outbox, setup, requests],
                )?;
            }
            let _span = span("store/commit");
            tx.commit()
        })?;
        Ok(())
    }

    /// Discard the session's compaction state, its part numbers and its replies' views.
    /// The highest history version it served stays (the floor, see the module notes), so
    /// a session moved back under the same id never serves a version apps already hold.
    pub fn erase(&self, session_ref: &str) -> Result<(), crate::Error> {
        self.0.with_conn(|conn| {
            // One transaction: a progress row left without its views' row would come back
            // as the state of a session moved here again under the same id.
            let tx = conn.unchecked_transaction()?;
            for table in [
                "runner_compaction_session",
                "runner_compaction_progress",
                "runner_part_number",
                "runner_reply_view",
            ] {
                tx.execute(
                    &format!("DELETE FROM {table} WHERE session_ref=?1"),
                    params![session_ref],
                )?;
            }
            tx.commit()
        })?;
        Ok(())
    }

    /// The recorded view of each of `mids` that has one.
    pub fn reply_views(
        &self,
        session_ref: &str,
        mids: &[&str],
    ) -> Result<std::collections::HashMap<String, AppliedView>, crate::Error> {
        let found: Vec<(String, String)> = self.0.with_read(|conn| {
            let mut statement = conn.prepare_cached(
                "SELECT mid,view FROM runner_reply_view WHERE session_ref=?1 AND mid=?2",
            )?;
            let mut found = Vec::new();
            for mid in mids {
                if let Some(row) = statement
                    .query_row(params![session_ref, mid], |row| {
                        Ok((row.get(0)?, row.get(1)?))
                    })
                    .optional()?
                {
                    found.push(row);
                }
            }
            Ok(found)
        })?;
        found
            .into_iter()
            .map(|(mid, view)| Ok((mid, serde_json::from_str(&view)?)))
            .collect()
    }

    /// Record the view each of `views`' replies was produced under, in one transaction.
    /// A reply already recorded keeps its view.
    pub fn put_reply_views(
        &self,
        session_ref: &str,
        views: &[(String, AppliedView)],
    ) -> Result<(), crate::Error> {
        if views.is_empty() {
            return Ok(());
        }
        let encoded: Vec<(&str, String)> = views
            .iter()
            .map(|(mid, view)| Ok((mid.as_str(), serde_json::to_string(view)?)))
            .collect::<Result<_, serde_json::Error>>()?;
        self.0.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            {
                let mut insert = tx.prepare_cached(
                    "INSERT OR IGNORE INTO runner_reply_view(session_ref,mid,view) VALUES(?1,?2,?3)",
                )?;
                for (mid, view) in &encoded {
                    insert.execute(params![session_ref, mid, view])?;
                }
            }
            tx.commit()
        })?;
        Ok(())
    }

    /// The lowest and highest numbers recorded for message `mid`'s parts.
    pub fn number_range(
        &self,
        session_ref: &str,
        mid: &str,
    ) -> Result<Option<(u64, u64)>, crate::Error> {
        let range: (Option<i64>, Option<i64>) = self.0.with_read(|conn| {
            conn.query_row(
                "SELECT min(number), max(number) FROM runner_part_number \
                 WHERE session_ref=?1 AND mid=?2",
                params![session_ref, mid],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })?;
        Ok(match range {
            (Some(low), Some(high)) => Some((
                u64::try_from(low).unwrap_or(0),
                u64::try_from(high).unwrap_or(0),
            )),
            _ => None,
        })
    }

    /// How many of `mids`, taken in order, have no part number recorded, up to the first
    /// that has: one read transaction for the whole walk, however long it is.
    pub fn unrecorded_run(&self, session_ref: &str, mids: &[&str]) -> Result<usize, crate::Error> {
        Ok(self.0.with_read(|conn| {
            let mut recorded = conn.prepare_cached(
                "SELECT 1 FROM runner_part_number WHERE session_ref=?1 AND mid=?2 LIMIT 1",
            )?;
            let mut count = 0;
            for mid in mids {
                if recorded.exists(params![session_ref, mid])? {
                    break;
                }
                count += 1;
            }
            Ok(count)
        })?)
    }

    /// Record that each `(number, mid, part)` was shown at `at_ms`, in one transaction. A
    /// number whose latest part is the same keeps its record; one now given to another
    /// part gets a new record from `at_ms`.
    pub fn record_numbers(
        &self,
        session_ref: &str,
        at_ms: u64,
        numbers: &[(u64, String, String)],
    ) -> Result<(), crate::Error> {
        self.write(session_ref, None, None, at_ms, numbers)
    }

    /// The message and part `number` named for a request rendered at `at_ms`: the
    /// latest part it was given at or before then.
    pub fn numbered(
        &self,
        session_ref: &str,
        number: u64,
        at_ms: u64,
    ) -> Result<Option<(String, String)>, crate::Error> {
        let number = i64::try_from(number).unwrap_or(i64::MAX);
        let at_ms = i64::try_from(at_ms).unwrap_or(i64::MAX);
        Ok(self.0.with_read(|conn| {
            conn.query_row(
                "SELECT mid,part FROM runner_part_number \
                 WHERE session_ref=?1 AND number=?2 AND since_ms<=?3 \
                 ORDER BY since_ms DESC LIMIT 1",
                params![session_ref, number, at_ms],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
        })?)
    }

    /// The highest history version the session ever served, 0 when none.
    pub fn history_floor(&self, session_ref: &str) -> Result<u64, crate::Error> {
        let floor = self.0.with_read(|conn| {
            conn.query_row(
                "SELECT history_version FROM runner_history_floor WHERE session_ref=?1",
                params![session_ref],
                |row| row.get::<_, i64>(0),
            )
            .optional()
        })?;
        Ok(floor.map_or(0, |floor| floor.max(0) as u64))
    }

    /// Record that the session served `version`. The floor only rises.
    pub fn raise_history_floor(&self, session_ref: &str, version: u64) -> Result<(), crate::Error> {
        let version = i64::try_from(version).map_err(|_| "history_version_too_large")?;
        self.0.with_conn(|conn| {
            conn.execute(
                "INSERT INTO runner_history_floor(session_ref,history_version) VALUES(?1,?2) \
                 ON CONFLICT(session_ref) DO UPDATE SET history_version=MAX(history_version,excluded.history_version)",
                params![session_ref, version],
            )
            .map(drop)
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;

/// Record in `tx` that each `(number, mid, part)` of `numbers` was shown at `at_ms`, as
/// [`CompactionStore::record_numbers`] says.
fn insert_numbers(
    tx: &rusqlite::Transaction<'_>,
    session_ref: &str,
    at_ms: u64,
    numbers: &[(u64, String, String)],
) -> rusqlite::Result<()> {
    if numbers.is_empty() {
        return Ok(());
    }
    let at_ms = i64::try_from(at_ms).unwrap_or(i64::MAX);
    let mut latest = tx.prepare_cached(
        "SELECT mid,part FROM runner_part_number \
         WHERE session_ref=?1 AND number=?2 ORDER BY since_ms DESC LIMIT 1",
    )?;
    let mut insert = tx.prepare_cached(
        "INSERT OR IGNORE INTO runner_part_number(session_ref,number,since_ms,mid,part) \
         VALUES(?1,?2,?3,?4,?5)",
    )?;
    for (number, mid, part) in numbers {
        let number = i64::try_from(*number).unwrap_or(i64::MAX);
        let current: Option<(String, String)> = latest
            .query_row(params![session_ref, number], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .optional()?;
        if current.as_ref() == Some(&(mid.clone(), part.clone())) {
            continue;
        }
        insert.execute(params![session_ref, number, at_ms, mid, part])?;
    }
    Ok(())
}
