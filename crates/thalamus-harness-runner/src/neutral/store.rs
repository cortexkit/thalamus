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

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use cortexkit_role_compaction::view::AppliedView;
use cortexkit_store::SqliteStore;
use rusqlite::{params, OptionalExtension};

use super::notices::Outbox;
use super::session::timing::span;
use super::views::{Rendered, Views};

/// Set a chat's starting number without overwriting an existing floor or other view state.
pub(crate) fn write_number_floor(
    db: &rusqlite::Connection,
    session_ref: &str,
    floor: u64,
) -> rusqlite::Result<()> {
    let encode = |error| rusqlite::Error::ToSqlConversionFailure(Box::new(error));
    let outbox = serde_json::to_string(&Outbox::default()).map_err(encode)?;
    let setup = serde_json::to_string(&SetupState::default()).map_err(encode)?;
    db.prepare_cached(
        "INSERT INTO runner_compaction_session(session_ref,views,outbox,setup)
         VALUES (?1,json_object('import_tag_floor',json(?2)),?3,?4)
         ON CONFLICT(session_ref) DO UPDATE
         SET views=json_set(views,'$.import_tag_floor',json(?2))
         WHERE json_extract(views,'$.import_tag_floor') IS NULL",
    )?
    .execute(params![session_ref, floor.to_string(), outbox, setup])?;
    Ok(())
}

mod omissions;
pub(crate) use omissions::recorded_for_message;
pub use omissions::seed_omitted_parts;
pub(super) use omissions::{Decision, OmissionWrite, PartDecision, Reseed};

/// A session's compaction state as stored.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Stored {
    pub views: Arc<Views>,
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
    /// A legacy floor adopts the new view's rule in the same commit as the view.
    pub(super) promote_floor: Option<crate::runner::signed_floor::Floor>,
    /// The views the store holds; the empty views when it holds none.
    saved_views: Arc<Views>,
    /// What `runner_compaction_progress` holds of the session; `None` while only an older
    /// build's row holds its outbox and Setup status, which the next save moves there.
    saved_state: Option<State>,
}

#[derive(Default)]
struct ExtraWrites<'a> {
    imported: bool,
    omissions: OmissionWrite<'a>,
    floor: Option<&'a crate::runner::signed_floor::Floor>,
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
    /// Compaction provider, serving provider and serving model at the last media Setup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_route: Option<(String, String, String)>,
    /// When the last Setup failed or was refused, so the next one waits for the next
    /// step instead of being sent in a loop.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_at_ms: Option<u64>,
    /// The latest Setup's refusal facts, scoped to the provider that answered it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup_refusal_causes: Option<(String, Vec<serde_json::Value>)>,
    /// Whether the provider's catalog entry listed `compaction-entry-speaks-for/v1` when
    /// the runner last called Setup (compaction contract W1.4): only then do the entries
    /// it is sent carry the agent each relayed message speaks for. Read again at every
    /// Setup and kept until the next, across restarts of this module. Omitted while
    /// false, so a session no such provider serves stores what it stored before.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub entry_speaks_for: bool,
    /// Whether the provider's catalog entry listed `compaction-signed-floor/v1` when the
    /// runner last called Setup (compaction contract W1.4, W3.5): only then do Setup and
    /// conditions carry the session's signed floor. Read at every Setup and kept until
    /// the next. Omitted while false, so a session no such provider serves stores what it
    /// stored before.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub signed_floor: bool,
    /// Whether the provider declared `compaction-notes-tokens/v1` at its latest
    /// Setup. False keeps the persistent notes in the notice's system count.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub notes_tokens: bool,
    /// Whether the provider declared `compaction-render-failed/v1` at its latest Setup
    /// (compaction contract W1.4, W6.6a): only then does a notice tell it that a host
    /// couldn't render its view (`view_refused` with `render_failed`). The fallback
    /// itself applies either way. Omitted while false, as the members above.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub render_failed: bool,
    /// Whether the provider declared `compaction-sealed-history/v1` at its latest Setup
    /// (compaction contract A15): only then do Setup and notices name the last message of a
    /// moved chat's sealed history. Omitted while false, as the members above.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sealed_history: bool,
    /// Whether the provider declared `compaction-host-compacted/v1` at its latest Setup
    /// (compaction contract M3): only then do Setup and notices name the newest message that
    /// the host's own compaction replaces. Omitted while false, as the members above.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub host_compacted: bool,
    /// The model provider's latest length refusal of one of the session's requests, kept
    /// until a view newer than the one applied then applies ([`KeptRefusal`]). Kept here
    /// so it survives a restart of this module without a table of its own. Omitted while
    /// there is none, so a session never refused stores what it stored before, and a
    /// build that doesn't know the member drops it at its next save, which only loses a
    /// ride.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub length_refusal: Option<KeptRefusal>,
}

/// A model provider's length refusal of one of a session's requests, kept for the
/// session's compaction provider (Magic Context's condition): the runner rides
/// `over_limit` with the provider's count right after the refusal, and when that ride
/// brings no view, the session's next request rides again with the same count.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct KeptRefusal {
    /// The request's size the provider stated, `None` when it stated none. Never an
    /// estimate of the runner's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_tokens: Option<u64>,
    /// The version of the view applied when the refusal was kept, `None` when none was:
    /// a view with a higher version applying since clears the refusal (view versions
    /// only grow).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_version: Option<u64>,
    /// A request still owes the provider a ride on this refusal: set when the refusal is
    /// kept, cleared when the ride sent right after it brought a view the runner kept,
    /// and cleared once a request has ridden on it. So a provider that answers `nothing`
    /// twice is not asked a third time; its next length refusal is the next signal.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ride_owed: bool,
}

impl KeptRefusal {
    /// Whether a view newer than the one applied when the refusal was kept is applied in
    /// `views`, which clears it.
    pub fn answered_by(&self, views: &Views) -> bool {
        views.applied.as_ref().map(|view| view.version) > self.applied_version
    }
}

struct CachedViews {
    views: Arc<Views>,
    legacy_requests: Vec<Rendered>,
}

/// One session's cached views. `retired` is set by [`CompactionStore::erase`], which
/// also unlinks the slot from the map; a retired slot is never used again.
#[derive(Default)]
struct ViewsSlot {
    cached: Option<CachedViews>,
    retired: bool,
}

type NumberFloor =
    dyn Fn(&rusqlite::Connection, &str) -> rusqlite::Result<Option<u64>> + Send + Sync;

pub struct CompactionStore {
    store: Arc<SqliteStore>,
    number_floor: Option<Box<NumberFloor>>,
    // The module's single-writer lease makes this the only live writer of views, but for a
    // chat that a move brings: its rows are written as they came, inside
    // [`Self::read_anew_after`]. Store restores restart the module; move-sessions runs
    // offline under the same lease. Both therefore start with an empty cache.
    //
    // Each session has its own slot, locked through that session's read or commit, so a
    // concurrent fetch cannot cache views older than a commit. Slots are per session
    // because a commit holds its slot while it waits for the store's single writer: one
    // lock for all sessions would make every other session's fetch wait too. A caller
    // that locks a retired slot drops it and looks the session up again, so it ends up
    // on the one live slot. The map's lock is only taken with no slot lock held, so the
    // two can't deadlock.
    views: Mutex<HashMap<String, Arc<Mutex<ViewsSlot>>>>,
    /// The sessions whose stored views skip one part's replaces of their applied view
    /// ([`super::views::RenderFallback::Skip`]): counted from the views when the store
    /// opens, kept with every views write after it.
    skipped: Mutex<HashSet<String>>,
    #[cfg(any(test, feature = "test-seams"))]
    parses: std::sync::atomic::AtomicUsize,
}

impl CompactionStore {
    fn slot(&self, session_ref: &str) -> Arc<Mutex<ViewsSlot>> {
        self.views
            .lock()
            .expect("compaction views cache")
            .entry(session_ref.to_owned())
            .or_default()
            .clone()
    }

    fn remove_slot(&self, session_ref: &str, slot: &Arc<Mutex<ViewsSlot>>) {
        let mut slots = self.views.lock().expect("compaction views cache");
        if slots
            .get(session_ref)
            .is_some_and(|current| Arc::ptr_eq(current, slot))
        {
            slots.remove(session_ref);
        }
    }

    fn with_slot<R>(
        &self,
        session_ref: &str,
        operation: impl FnOnce(&mut ViewsSlot, &Arc<Mutex<ViewsSlot>>) -> R,
    ) -> R {
        self.with_slot_from(session_ref, self.slot(session_ref), operation)
    }

    /// Keep a reader from caching pre-admission Views while the runner commits the
    /// new session and its first view together. A failed transaction publishes nothing.
    pub(crate) fn commit_admission<E>(
        &self,
        session_ref: &str,
        admit: impl FnOnce() -> Result<Views, E>,
    ) -> Result<(), E> {
        self.with_slot(session_ref, |slot, _| {
            let views = admit()?;
            slot.cached = Some(CachedViews {
                views: Arc::new(views),
                legacy_requests: Vec::new(),
            });
            Ok(())
        })
    }

    /// Run `write`, which may put the rows of another copy of the session into the store, and
    /// read its views from there afterwards. No reader keeps the views from before meanwhile.
    pub(crate) fn read_anew_after<R>(&self, session_ref: &str, write: impl FnOnce() -> R) -> R {
        self.with_slot(session_ref, |slot, _| {
            let written = write();
            slot.cached = None;
            written
        })
    }

    fn with_slot_from<R>(
        &self,
        session_ref: &str,
        mut slot: Arc<Mutex<ViewsSlot>>,
        operation: impl FnOnce(&mut ViewsSlot, &Arc<Mutex<ViewsSlot>>) -> R,
    ) -> R {
        loop {
            let mut state = slot.lock().expect("session compaction views cache");
            if !state.retired {
                return operation(&mut state, &slot);
            }
            drop(state);
            self.remove_slot(session_ref, &slot);
            slot = self.slot(session_ref);
        }
    }

    /// Open with the import records' starting part numbers (`Views::import_tag_floor`).
    /// Before any session serves, restore missing floors only for the sessions named by
    /// `sessions_with_floors`.
    pub fn open_with_number_floor(
        store: Arc<SqliteStore>,
        sessions_with_floors: impl FnOnce(&rusqlite::Connection) -> rusqlite::Result<Vec<String>>,
        number_floor: impl Fn(&rusqlite::Connection, &str) -> rusqlite::Result<Option<u64>>
            + Send
            + Sync
            + 'static,
    ) -> Result<Self, crate::Error> {
        let mut opened = Self::open(store)?;
        opened.restore_number_floors_at_open(sessions_with_floors, &number_floor)?;
        opened.number_floor = Some(Box::new(number_floor));
        Ok(opened)
    }

    pub fn open(store: Arc<SqliteStore>) -> Result<Self, crate::Error> {
        crate::store_schema::migrate_main(&store)?;
        // The sessions whose views skip one part's replaces of their applied view, counted
        // once at the start over the views themselves: few sessions hold views, so one read
        // of them all costs little, and every views write keeps the count after it.
        let skipped = store.with_read(|conn| {
            let mut query = conn.prepare(
                "SELECT session_ref FROM runner_compaction_session \
                 WHERE json_valid(views) \
                 AND json_extract(views,'$.render_fallback.served')='skip' \
                 AND json_extract(views,'$.render_fallback.version')=json_extract(views,'$.applied.version')",
            )?;
            let rows = query.query_map([], |row| row.get::<_, String>(0))?;
            rows.collect::<rusqlite::Result<HashSet<String>>>()
        })?;
        Ok(Self {
            store,
            number_floor: None,
            views: Mutex::default(),
            skipped: Mutex::new(skipped),
            #[cfg(any(test, feature = "test-seams"))]
            parses: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn restore_number_floors_at_open(
        &self,
        sessions_with_floors: impl FnOnce(&rusqlite::Connection) -> rusqlite::Result<Vec<String>>,
        source: &NumberFloor,
    ) -> Result<(), crate::Error> {
        let floors = self.store.with_read(|conn| {
            let candidates = sessions_with_floors(conn)?;
            let mut missing = conn.prepare_cached(
                "SELECT CASE WHEN json_valid(views) THEN json_extract(views, '$.import_tag_floor') IS NULL
                 ELSE 0 END FROM runner_compaction_session WHERE session_ref=?1",
            )?;
            let mut floors = Vec::new();
            for session_ref in candidates {
                let needs_floor = missing
                    .query_row([&session_ref], |row| row.get::<_, bool>(0))
                    .optional()?
                    .unwrap_or(true);
                if !needs_floor {
                    continue;
                }
                if let Some(floor) = source(conn, &session_ref)? {
                    floors.push((session_ref, floor));
                }
            }
            Ok(floors)
        })?;
        self.write_number_floors(
            floors
                .iter()
                .map(|(session, floor)| (session.as_str(), *floor)),
        )
    }

    fn restore_number_floor(&self, session_ref: &str) -> Result<Option<u64>, crate::Error> {
        let Some(source) = &self.number_floor else {
            return Ok(None);
        };
        let Some(floor) = self.store.with_read(|conn| source(conn, session_ref))? else {
            return Ok(None);
        };
        self.write_number_floors([(session_ref, floor)])?;
        Ok(Some(floor))
    }

    /// Write the floor only when it is missing, without changing other stored fields.
    fn write_number_floors<'a>(
        &self,
        floors: impl IntoIterator<Item = (&'a str, u64)>,
    ) -> Result<(), crate::Error> {
        let mut floors = floors.into_iter().peekable();
        if floors.peek().is_none() {
            return Ok(());
        }
        self.store.with_conn_fenced(|tx| {
            for (session_ref, floor) in floors {
                write_number_floor(tx, session_ref, floor)?;
            }
            Ok(())
        })?;
        Ok(())
    }

    pub(super) fn seed_number_floor(
        &self,
        session_ref: &str,
        floor: u64,
    ) -> Result<(), crate::Error> {
        self.read_anew_after(session_ref, || {
            self.write_number_floors([(session_ref, floor)])
        })
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub(super) fn parse_count(&self) -> usize {
        self.parses.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many sessions' applied views render without one part's replaces because their
    /// host couldn't render them ([`super::views::RenderFallback::Skip`]).
    pub fn views_with_skipped_edits(&self) -> usize {
        self.skipped.lock().expect("skipped views").len()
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
            promote_floor: None,
            saved_views: stored.views.clone(),
            saved_state: state_stored.then(|| State::of(&stored)),
            stored,
        })
    }

    /// The session's state, and whether `runner_compaction_progress` describes it: false
    /// while an older build's row still holds its outbox and Setup status.
    fn fetch(&self, session_ref: &str) -> Result<(Stored, bool), crate::Error> {
        self.with_slot(session_ref, |slot, _| {
            self.fetch_cached(session_ref, &mut slot.cached)
        })
    }

    fn fetch_cached(
        &self,
        session_ref: &str,
        cache: &mut Option<CachedViews>,
    ) -> Result<(Stored, bool), crate::Error> {
        let cached = cache.is_some();
        type Columns = [Option<String>; 6];
        // One statement, so both rows are read as one write left them.
        let columns: Columns = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT CASE WHEN ?2 THEN NULL ELSE v.views END, v.outbox, v.setup, s.outbox, s.setup, s.requests \
                 FROM (SELECT ?1 AS session_ref) AS k \
                 LEFT JOIN runner_compaction_session v ON v.session_ref=k.session_ref \
                 LEFT JOIN runner_compaction_progress s ON s.session_ref=k.session_ref",
                params![session_ref, cached],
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
        if !cached {
            let mut views: Views = match views {
                Some(views) => {
                    #[cfg(any(test, feature = "test-seams"))]
                    self.parses
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    serde_json::from_str(&views)?
                }
                None => Views::default(),
            };
            if views.import_tag_floor.is_none() {
                views.import_tag_floor = self.restore_number_floor(session_ref)?;
            }
            let legacy_requests = std::mem::take(&mut views.legacy_requests);
            *cache = Some(CachedViews {
                views: Arc::new(views),
                legacy_requests,
            });
        }
        let cached = cache.as_ref().expect("cached views");
        let views = cached.views.clone();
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
                    requests: cached.legacy_requests.clone(),
                    outbox: serde_json::from_str(&outbox)?,
                    setup: serde_json::from_str(&setup)?,
                };
                Ok((stored, false))
            }
            // A session with no state at all: its empty state is what the store holds.
            _ => Ok((
                Stored {
                    views,
                    ..Stored::default()
                },
                true,
            )),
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
        self.save_with_parts(
            session_ref,
            loaded,
            at_ms,
            numbers,
            OmissionWrite::default(),
        )
    }

    fn save_with_parts(
        &self,
        session_ref: &str,
        loaded: &mut Loaded,
        at_ms: u64,
        numbers: &[(u64, String, String)],
        omissions: OmissionWrite<'_>,
    ) -> Result<(), crate::Error> {
        let views_changed = !Arc::ptr_eq(&loaded.stored.views, &loaded.saved_views);
        let state_changed = loaded
            .saved_state
            .as_ref()
            .is_none_or(|saved| !saved.holds(&loaded.stored));
        if !views_changed
            && !state_changed
            && numbers.is_empty()
            && omissions.parts.is_empty()
            && loaded.promote_floor.is_none()
        {
            return Ok(());
        }
        self.write(
            session_ref,
            views_changed.then_some(&loaded.stored.views),
            state_changed.then_some(&loaded.stored),
            at_ms,
            numbers,
            ExtraWrites {
                omissions,
                floor: loaded.promote_floor.as_ref(),
                imported: loaded.stored.views.import_tag_floor.is_some(),
            },
        )?;
        loaded.promote_floor = None;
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
    #[cfg(any(test, feature = "test-seams"))]
    pub fn put(&self, session_ref: &str, stored: &Stored) -> Result<(), crate::Error> {
        self.write(
            session_ref,
            Some(&stored.views),
            Some(stored),
            0,
            &[],
            ExtraWrites::default(),
        )
    }

    /// Write `views` to the views' row, the outbox, Setup status and requests of `state`
    /// to the progress row, each when given, and `numbers` shown at `at_ms`
    /// ([`Self::record_numbers`]), in one transaction.
    fn write(
        &self,
        session_ref: &str,
        views: Option<&Arc<Views>>,
        state: Option<&Stored>,
        at_ms: u64,
        numbers: &[(u64, String, String)],
        extra: ExtraWrites<'_>,
    ) -> Result<(), crate::Error> {
        let encoded_views = views
            .map(|views| serde_json::to_string(views.as_ref()))
            .transpose()?;
        // Whether the views written skip one part's replaces ([`Self::skipped`]).
        let skips = views.map(|views| {
            matches!(
                views.fallback(),
                Some(super::views::RenderFallback::Skip { .. })
            )
        });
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
        // Held from the last statement until the commit after it.
        let committing = std::cell::Cell::new(None);
        // Fenced, as every runner write is: during a deploy the draining process can still
        // finish a notice or a step after its replacement took the store over, and must
        // not put back an outbox, a Setup status or views the new process already moved
        // past. Its write is refused instead.
        self.with_slot(session_ref, |slot, _| {
        self.store.with_conn_fenced(|tx| {
            drop(waiting);
            insert_numbers(tx, session_ref, at_ms, numbers)?;
            omissions::insert(tx, session_ref, extra.omissions.parts)?;
            if let Some(reseed) = extra.omissions.reseed {
                reseed.write(tx, session_ref, extra.imported)?;
            }
            if let Some(floor) = extra.floor {
                crate::runner::store::signed_floor::write_floor_binding(tx, session_ref, floor)?;
            }
            if let Some(views) = &encoded_views {
                tx.execute(
                    "INSERT INTO runner_compaction_session(session_ref,views,outbox,setup) VALUES(?1,?2,?3,?4) \
                     ON CONFLICT(session_ref) DO UPDATE SET views=excluded.views",
                    params![session_ref, views, empty_outbox, empty_setup],
                )?;
            }
            if let Some(view) = views.and_then(|views| views.applied.as_ref()) {
                crate::runner::media_limits::prune_media_notes(tx, session_ref, view)?;
            }
            if let Some((outbox, setup, requests)) = &state {
                tx.execute(
                    "INSERT INTO runner_compaction_progress(session_ref,outbox,setup,requests) VALUES(?1,?2,?3,?4) \
                     ON CONFLICT(session_ref) DO UPDATE SET \
                     outbox=excluded.outbox,setup=excluded.setup,requests=excluded.requests",
                    params![session_ref, outbox, setup, requests],
                )?;
            }
            committing.set(Some(span("store/commit")));
            Ok(())
        })?;
        if let Some(views) = views {
            let mut skipped = self.skipped.lock().expect("skipped views");
            if skips == Some(true) {
                skipped.insert(session_ref.to_owned());
            } else {
                skipped.remove(session_ref);
            }
            drop(skipped);
            slot.cached = Some(CachedViews {
                    views: views.clone(),
                    legacy_requests: Vec::new(),
                });
        }
        Ok(())
        })
    }

    /// Discard the session's compaction state, its part numbers and its replies' views.
    /// The highest history version it served stays (the floor, see the module notes), so
    /// a session moved back under the same id never serves a version apps already hold.
    pub fn erase(&self, session_ref: &str) -> Result<(), crate::Error> {
        // One transaction: a progress row left without its views' row would come back as
        // the state of a session moved here again under the same id. Fenced as
        // [`Self::write`] is.
        let slot = self.with_slot(session_ref, |state, slot| {
            self.store.with_conn_fenced(|tx| {
                for table in [
                    "runner_compaction_session",
                    "runner_compaction_progress",
                    "runner_part_number",
                    "runner_part_omission",
                    "runner_reply_view",
                    "runner_statement_seq",
                ] {
                    tx.execute(
                        &format!("DELETE FROM {table} WHERE session_ref=?1"),
                        params![session_ref],
                    )?;
                }
                Ok(())
            })?;
            self.skipped
                .lock()
                .expect("skipped views")
                .remove(session_ref);
            state.cached = None;
            state.retired = true;
            Ok::<_, crate::Error>(slot.clone())
        })?;
        self.remove_slot(session_ref, &slot);
        Ok(())
    }

    /// The recorded view of each of `mids` that has one.
    pub fn reply_views(
        &self,
        session_ref: &str,
        mids: &[&str],
    ) -> Result<std::collections::HashMap<String, AppliedView>, crate::Error> {
        let found: Vec<(String, String)> = self.store.with_read(|conn| {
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
        // Fenced as [`Self::write`] is.
        self.store.with_conn_fenced(|tx| {
            let mut insert = tx.prepare_cached(
                "INSERT OR IGNORE INTO runner_reply_view(session_ref,mid,view) VALUES(?1,?2,?3)",
            )?;
            for (mid, view) in &encoded {
                insert.execute(params![session_ref, mid, view])?;
            }
            Ok(())
        })?;
        Ok(())
    }

    /// The lowest and highest numbers recorded for message `mid`'s parts.
    pub fn number_range(
        &self,
        session_ref: &str,
        mid: &str,
    ) -> Result<Option<(u64, u64)>, crate::Error> {
        let range: (Option<i64>, Option<i64>) = self.store.with_read(|conn| {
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

    /// The highest number recorded for any part of the session, on any request, including
    /// numbers recorded for messages an undo has since removed. One lookup at the end of
    /// the session's primary-key range, never a scan of other sessions' numbers.
    pub fn highest_number(&self, session_ref: &str) -> Result<Option<u64>, crate::Error> {
        let highest: Option<i64> = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT max(number) FROM runner_part_number WHERE session_ref=?1",
                params![session_ref],
                |row| row.get(0),
            )
        })?;
        Ok(highest.map(|number| u64::try_from(number).unwrap_or(0)))
    }

    /// How many of `mids`, taken in order, have no part number recorded, up to the first
    /// that has: one read transaction for the whole walk, however long it is.
    pub fn unrecorded_run(&self, session_ref: &str, mids: &[&str]) -> Result<usize, crate::Error> {
        Ok(self.store.with_read(|conn| {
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
        self.write(
            session_ref,
            None,
            None,
            at_ms,
            numbers,
            ExtraWrites::default(),
        )
    }

    /// When a request first showed any part of message `mid` under a number, or `None`
    /// when no request numbered it yet. A reply is first numbered by the request after
    /// the one that wrote it, so this bounds when that writing request was rendered.
    pub fn first_numbered_at(
        &self,
        session_ref: &str,
        mid: &str,
    ) -> Result<Option<u64>, crate::Error> {
        let first: Option<i64> = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT min(since_ms) FROM runner_part_number WHERE session_ref=?1 AND mid=?2",
                params![session_ref, mid],
                |row| row.get(0),
            )
        })?;
        Ok(first.map(|at| u64::try_from(at).unwrap_or(0)))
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
        Ok(self.store.with_read(|conn| {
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

    /// Every message and part `number` was ever given in the session, oldest first.
    pub fn numbered_ever(
        &self,
        session_ref: &str,
        number: u64,
    ) -> Result<Vec<(String, String)>, crate::Error> {
        let number = i64::try_from(number).unwrap_or(i64::MAX);
        Ok(self.store.with_read(|conn| {
            conn.prepare_cached(
                "SELECT mid,part FROM runner_part_number \
                 WHERE session_ref=?1 AND number=?2 ORDER BY since_ms",
            )?
            .query_map(params![session_ref, number], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect()
        })?)
    }

    /// The highest statement stamp the session has reserved, 0 when none: every stamp
    /// it ever sent is at most this.
    pub fn statement_seq_reserved(&self, session_ref: &str) -> Result<u64, crate::Error> {
        let reserved = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT reserved_through FROM runner_statement_seq WHERE session_ref=?1",
                params![session_ref],
                |row| row.get::<_, i64>(0),
            )
            .optional()
        })?;
        Ok(reserved.map_or(0, |reserved| reserved.max(0) as u64))
    }

    /// Record that the session may use statement stamps up to `through`. The stored value
    /// only rises, so a slower writer can never lower it.
    pub fn reserve_statement_seq(
        &self,
        session_ref: &str,
        through: u64,
    ) -> Result<(), crate::Error> {
        let through = i64::try_from(through).map_err(|_| "statement_seq_too_large")?;
        // Refused, like [`Self::write`], for a process that another has since replaced as
        // this store's writer: its reservation must not land beside the new writer's.
        self.store.with_conn_fenced(|conn| {
            conn.execute(
                "INSERT INTO runner_statement_seq(session_ref,reserved_through) VALUES(?1,?2) \
                 ON CONFLICT(session_ref) DO UPDATE SET reserved_through=MAX(reserved_through,excluded.reserved_through)",
                params![session_ref, through],
            )
            .map(drop)
        })?;
        Ok(())
    }

    /// The highest history version the session ever served, 0 when none.
    pub fn history_floor(&self, session_ref: &str) -> Result<u64, crate::Error> {
        let floor = self.store.with_read(|conn| {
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
        // Fenced as [`Self::write`] is.
        self.store.with_conn_fenced(|conn| {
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

/// Record in `tx` that the provider no longer manages the session, so the session's next
/// statement to it is a Setup. Only Setup's `ready` changes: the views, the outbox and the
/// rest of the Setup status stay. Both places the answer is read from are cleared: the
/// progress row, and the views' row whose older Setup column is read while a session has
/// no progress row yet ([`CompactionStore::load`]). A store without these tables has no
/// Setup to forget.
pub(crate) fn forget_setup(
    tx: &rusqlite::Transaction<'_>,
    session_ref: &str,
) -> rusqlite::Result<()> {
    for table in ["runner_compaction_progress", "runner_compaction_session"] {
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
            [table],
            |row| row.get(0),
        )?;
        if exists {
            tx.execute(
                &format!(
                    "UPDATE {table} SET setup=json_set(setup,'$.ready',json('false')) WHERE session_ref=?1"
                ),
                [session_ref],
            )?;
        }
    }
    Ok(())
}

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

#[cfg(test)]
mod superseded_writer {
    use super::*;

    /// Every row of the compaction state tables, in a fixed order.
    fn rows(conn: &rusqlite::Connection) -> Vec<String> {
        let mut rows = Vec::new();
        for table in [
            "runner_compaction_session",
            "runner_compaction_progress",
            "runner_part_number",
            "runner_reply_view",
            "runner_history_floor",
            "runner_statement_seq",
        ] {
            let mut query = conn
                .prepare(&format!("SELECT * FROM {table} ORDER BY 1, 2"))
                .unwrap();
            let width = query.column_count();
            let found = query
                .query_map([], |row| {
                    (0..width)
                        .map(|at| {
                            row.get::<_, rusqlite::types::Value>(at)
                                .map(|v| format!("{v:?}"))
                        })
                        .collect::<rusqlite::Result<Vec<_>>>()
                        .map(|values| format!("{table}: {}", values.join(" | ")))
                })
                .unwrap();
            rows.extend(found.map(Result::unwrap));
        }
        rows
    }

    /// A newer writer that took the store over stamps a fence epoch above this store's,
    /// as when a draining process is still running after its replacement took the lease.
    /// Every compaction-state write the older process then makes is refused, and what the
    /// newer process stored stays as it was.
    #[test]
    fn a_superseded_writer_changes_no_compaction_state() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.db");
        let (store, _ledger) = crate::tests::open(&path);
        let compaction = CompactionStore::open(store.clone()).unwrap();
        let mut stored = Stored::default();
        stored.outbox.wrote();
        compaction.put("s1", &stored).unwrap();
        compaction
            .record_numbers("s1", 5, &[(1, "m1".into(), "p1".into())])
            .unwrap();
        compaction
            .put_reply_views("s1", &[("m1".into(), AppliedView::new(1, "c"))])
            .unwrap();
        compaction.raise_history_floor("s1", 3).unwrap();
        compaction.reserve_statement_seq("s1", 1_000).unwrap();

        let newer = rusqlite::Connection::open(&path).unwrap();
        newer
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS cortexkit_fence (
                     id INTEGER PRIMARY KEY CHECK (id = 0), epoch INTEGER NOT NULL)",
            )
            .unwrap();
        newer
            .execute(
                "INSERT INTO cortexkit_fence (id, epoch) VALUES (0, ?1)
                 ON CONFLICT(id) DO UPDATE SET epoch = excluded.epoch",
                [store.epoch() as i64 + 1],
            )
            .unwrap();
        let before = rows(&newer);
        assert!(!before.is_empty());

        let mut changed = Stored::default();
        changed.setup.ready = true;
        let mut saved = compaction.load_to_change("s1").unwrap();
        saved.stored.setup.ready = true;
        let writes: [(&str, Result<(), crate::Error>); 7] = [
            ("put", compaction.put("s1", &changed)),
            ("save", compaction.save("s1", &mut saved)),
            (
                "record_numbers",
                compaction.record_numbers("s1", 9, &[(2, "m2".into(), "p2".into())]),
            ),
            (
                "put_reply_views",
                compaction.put_reply_views("s1", &[("m2".into(), AppliedView::new(2, "d"))]),
            ),
            (
                "raise_history_floor",
                compaction.raise_history_floor("s1", 7),
            ),
            (
                "reserve_statement_seq",
                compaction.reserve_statement_seq("s1", 2_000),
            ),
            ("erase", compaction.erase("s1")),
        ];
        for (name, written) in writes {
            let refused = written.expect_err(name).to_string();
            assert!(
                refused.contains("fenced write rejected"),
                "{name} refused for the wrong reason: {refused}"
            );
        }
        assert_eq!(rows(&newer), before);
    }
}
