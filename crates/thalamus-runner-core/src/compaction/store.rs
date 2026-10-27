use super::{
    contract::{
        notice::{AdvanceNotice, Event, LastUsage, MarkerOutcome, NoticeDescent, ViewReady},
        view::{dispose_fetched, CompactionView, ViewCut, ViewDisposition},
    },
    plan::{self, Harness, Index, Plan, PlanOutcome, SignedPolicy, TagRender, Transcript},
    source::Source,
};
use cortexkit_store::{Migration, SqliteStore, StoreError};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;
use std::{borrow::Cow, cell::RefCell, collections::HashMap};
use std::{
    collections::{BTreeMap, HashSet},
    fmt,
    sync::{Arc, Mutex},
};
use thalamus_high_water::HighWater;

pub const NAMESPACE: &str = "runner_compaction";
// runner_compaction_view owns immutable view bytes; state records scalar progress.
// Version 4 drops the table of first-render tag choices: numbers are computed from the
// transcript, so there is no per-part choice left to remember.
pub const MIGRATIONS:&[Migration]=&[Migration {version:1,statements:"
CREATE TABLE runner_compaction_state(session TEXT PRIMARY KEY, high_water TEXT NOT NULL, seq TEXT NOT NULL, provider TEXT, applied_version TEXT, pending_version TEXT, marker_done INTEGER NOT NULL);
CREATE TABLE runner_compaction_view(session TEXT NOT NULL, version TEXT NOT NULL, view TEXT NOT NULL, PRIMARY KEY(session,version)) WITHOUT ROWID;
CREATE TABLE runner_compaction_applied(session TEXT PRIMARY KEY, version TEXT NOT NULL);
CREATE TABLE runner_compaction_pending(session TEXT PRIMARY KEY, version TEXT NOT NULL);
CREATE TABLE runner_compaction_decision(session TEXT NOT NULL, mid TEXT NOT NULL, part TEXT NOT NULL, tagged INTEGER NOT NULL, PRIMARY KEY(session,mid,part)) WITHOUT ROWID;
CREATE TABLE runner_compaction_strip(session TEXT NOT NULL, mid TEXT NOT NULL, part TEXT NOT NULL, PRIMARY KEY(session,mid,part)) WITHOUT ROWID;
CREATE TABLE runner_compaction_lineage(session TEXT NOT NULL, lineage TEXT NOT NULL, PRIMARY KEY(session,lineage)) WITHOUT ROWID;
CREATE TABLE runner_compaction_event(id INTEGER PRIMARY KEY, session TEXT NOT NULL, tokens TEXT NOT NULL, UNIQUE(session,tokens));
CREATE INDEX runner_compaction_event_session ON runner_compaction_event(session,id);
CREATE TABLE runner_compaction_notice(session TEXT NOT NULL, seq TEXT NOT NULL, headers TEXT NOT NULL, PRIMARY KEY(session,seq));
"}, Migration {version:2, statements:"
CREATE TABLE runner_compaction_part_map(session TEXT PRIMARY KEY, old_lineage TEXT NOT NULL, lineage TEXT NOT NULL, mapping TEXT NOT NULL);
"}, Migration {version:3, statements:"
CREATE TABLE runner_compaction_notice_batch(session TEXT NOT NULL, batch TEXT NOT NULL, headers TEXT NOT NULL, PRIMARY KEY(session,batch));
"}, Migration {version:4, statements:"
DROP TABLE runner_compaction_decision;
"}];

/// A retained part's old and replacement addresses. The harness verifies the
/// complete part bytes and provider state before including it in this mapping.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct RetainedPart {
    pub mid: String,
    pub old_part: String,
    pub new_part: String,
}

/// Transfer only retained strips inside the runner's replacement transaction. Read
/// the old rows before deleting them so shifted indexes cannot overwrite each other.
/// The mapping is durable with the replacement history.
pub fn transfer_part_state(
    conn: &Connection,
    session: &str,
    old_lineage: &str,
    lineage: &str,
    retained: &[RetainedPart],
) -> rusqlite::Result<()> {
    let mapping = serde_json::to_string(retained).map_err(sql_json)?;
    let mut query =
        conn.prepare("SELECT mid,part FROM runner_compaction_strip WHERE session=?1")?;
    let mut rows = query.query([session])?;
    let mut moved = Vec::new();
    while let Some(row) = rows.next()? {
        let mid: String = row.get(0)?;
        let part: String = row.get(1)?;
        if let Some(target) = retained.iter().find(|p| p.mid == mid && p.old_part == part) {
            moved.push((mid, target.new_part.clone()));
        }
    }
    drop(rows);
    drop(query);
    conn.execute(
        "DELETE FROM runner_compaction_strip WHERE session=?1",
        [session],
    )?;
    for (mid, part) in moved {
        conn.execute(
            "INSERT INTO runner_compaction_strip VALUES (?1,?2,?3)",
            params![session, mid, part],
        )?;
    }
    conn.execute("INSERT INTO runner_compaction_part_map VALUES (?1,?2,?3,?4) ON CONFLICT(session) DO UPDATE SET old_lineage=excluded.old_lineage,lineage=excluded.lineage,mapping=excluded.mapping", params![session,old_lineage,lineage,mapping])?;
    Ok(())
}

fn check_part_lineage(conn: &Connection, session: &str, lineage: &str) -> rusqlite::Result<()> {
    let current: Option<String> = conn
        .query_row(
            "SELECT lineage FROM runner_compaction_part_map WHERE session=?1",
            [session],
            |r| r.get(0),
        )
        .optional()?;
    if current.is_some_and(|current| current != lineage) {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(())
}
#[derive(Debug)]
pub enum Error {
    Store(StoreError),
    Tag(crate::TagError),
    Invalid(String),
    /// The notice could not be counted on the store's high-water clock, for example
    /// because the sidecar's next reservation could not be written. Nothing was
    /// recorded: a sequence number from an unreserved block could be reused after a
    /// restore.
    HighWater(thalamus_high_water::Error),
    /// The transcript source could not supply an entry the boundary needs, for example a
    /// store read that failed. Nothing was decided or recorded; a later boundary retries.
    Source(String),
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}
impl From<StoreError> for Error {
    fn from(e: StoreError) -> Self {
        Self::Store(e)
    }
}
impl From<crate::TagError> for Error {
    fn from(e: crate::TagError) -> Self {
        Self::Tag(e)
    }
}
fn sql_json(e: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(e))
}
fn number(value: String) -> rusqlite::Result<u64> {
    value.parse().map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
    })
}
#[derive(Clone, Default, PartialEq, Eq)]
struct Scalar {
    high_water: u64,
    seq: u64,
    provider: Option<String>,
    applied: Option<u64>,
    pending: Option<u64>,
    marker_done: bool,
}
fn read_scalar(conn: &Connection, session: &str) -> rusqlite::Result<Option<Scalar>> {
    conn.query_row("SELECT high_water,seq,provider,applied_version,pending_version,marker_done FROM runner_compaction_state WHERE session=?1",[session],|row|Ok(Scalar {high_water:number(row.get(0)?)?,seq:number(row.get(1)?)?,provider:row.get(2)?,applied:row.get::<_,Option<String>>(3)?.map(number).transpose()?,pending:row.get::<_,Option<String>>(4)?.map(number).transpose()?,marker_done:row.get(5)?})).optional()
}
fn write_scalar(conn: &Connection, session: &str, state: &Scalar) -> rusqlite::Result<()> {
    conn.execute("INSERT INTO runner_compaction_state VALUES (?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(session) DO UPDATE SET high_water=excluded.high_water,seq=excluded.seq,provider=excluded.provider,applied_version=excluded.applied_version,pending_version=excluded.pending_version,marker_done=excluded.marker_done",params![session,state.high_water.to_string(),state.seq.to_string(),state.provider,state.applied.map(|n|n.to_string()),state.pending.map(|n|n.to_string()),state.marker_done])?;
    Ok(())
}
fn event(conn: &Connection, session: &str, events: Vec<Event>) -> rusqlite::Result<()> {
    let tokens: Vec<_> = events.iter().map(Event::token).collect();
    conn.execute(
        "INSERT OR IGNORE INTO runner_compaction_event(session,tokens) VALUES (?1,?2)",
        params![session, serde_json::to_string(&tokens).map_err(sql_json)?],
    )?;
    Ok(())
}
fn marker_pending(conn: &Connection, session: &str) -> rusqlite::Result<bool> {
    conn.query_row("SELECT EXISTS(SELECT 1 FROM runner_compaction_event WHERE session=?1 AND tokens LIKE '%marker_outcome:%')",[session],|r|r.get(0))
}
fn discard(
    conn: &Connection,
    session: &str,
    state: &mut Scalar,
    version: u64,
    revert_below: u64,
) -> rusqlite::Result<()> {
    event(
        conn,
        session,
        vec![
            Event::RevertBelow(revert_below),
            Event::ViewDiscarded(version),
        ],
    )?;
    state.high_water = state.high_water.max(version);
    Ok(())
}
fn load_view(
    conn: &Connection,
    session: &str,
    table: &str,
) -> rusqlite::Result<Option<Arc<CompactionView>>> {
    let json: Option<String> = conn
        .query_row(
            &format!("SELECT v.view FROM runner_compaction_view v JOIN {table} p ON p.session=v.session AND p.version=v.version WHERE p.session=?1"),
            [session],
            |r| r.get(0),
        )
        .optional()?;
    json.map(|json| serde_json::from_str(&json).map(Arc::new).map_err(sql_json))
        .transpose()
}
struct Cache {
    tag_edits: plan::TagEdits,
    scalar: Scalar,
    applied: Option<Arc<CompactionView>>,
    pending: Option<Arc<CompactionView>>,
    plan: Option<Plan>,
    index: Index,
    strips: HashSet<(String, String)>,
    lineage: Option<String>,
    first: Option<u64>,
    seen: usize,
    last_mid: Option<String>,
    /// How the cached plan rendered tags: which numbering (by its generation), and
    /// whether the runner rendered the numbers or only the drop placeholders.
    tags: TagsKey,
    deferred: Vec<u64>,
    staged_cut: Option<StagedCut>,
}

#[derive(Clone)]
struct StagedCut {
    view: Arc<CompactionView>,
    provider: String,
    strips: Vec<(String, String)>,
    events: Vec<Event>,
}

/// The durable half of a native cut. Write it in the transaction that installs
/// the runner's new lineage, then refresh the engine after that transaction commits.
pub struct CutCommit {
    session: String,
    staged: StagedCut,
}

impl CutCommit {
    /// The caller supplies its already-fenced lineage transaction. This method
    /// changes no cache, so a rollback cannot expose a partially activated cut.
    pub fn write(&self, conn: &Connection) -> rusqlite::Result<()> {
        let version = self.staged.view.view_version;
        let mut scalar = read_scalar(conn, &self.session)?.ok_or(rusqlite::Error::InvalidQuery)?;
        if scalar.pending != Some(version) || marker_pending(conn, &self.session)? {
            return Err(rusqlite::Error::InvalidQuery);
        }
        conn.execute("INSERT INTO runner_compaction_applied SELECT session,version FROM runner_compaction_pending WHERE session=?1 ON CONFLICT(session) DO UPDATE SET version=excluded.version", [&self.session])?;
        conn.execute(
            "DELETE FROM runner_compaction_pending WHERE session=?1",
            [&self.session],
        )?;
        for (mid, part) in &self.staged.strips {
            conn.execute(
                "INSERT OR IGNORE INTO runner_compaction_strip VALUES (?1,?2,?3)",
                params![self.session, mid, part],
            )?;
        }
        for item in &self.staged.events {
            event(conn, &self.session, vec![item.clone()])?;
        }
        let cut = self
            .staged
            .view
            .cut
            .as_ref()
            .ok_or(rusqlite::Error::InvalidQuery)?;
        event(
            conn,
            &self.session,
            vec![Event::MarkerOutcome {
                cut_id: cut.cut_id.clone(),
                outcome: MarkerOutcome::Applied,
            }],
        )?;
        scalar.high_water = scalar.high_water.max(version);
        scalar.applied = Some(version);
        scalar.pending = None;
        scalar.marker_done = true;
        scalar.provider = Some(self.staged.provider.clone());
        write_scalar(conn, &self.session, &scalar)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CutMode {
    Apply,
    Stage,
    KeepCurrent,
}
/// What a cached plan's tag rendering depended on. A different key rebuilds the plan,
/// since an earlier part's number may differ.
type TagsKey = Option<(bool, u64)>;
fn tags_key(tags: TagRender<'_>) -> TagsKey {
    match tags {
        TagRender::Off => None,
        TagRender::Render(numbering) => Some((true, numbering.generation())),
        TagRender::Frozen(numbering) => Some((false, numbering.generation())),
    }
}
impl Cache {
    /// Whether the entries this cache was built from are still the source's first
    /// `seen` entries: same lineage and first ordinal, at least as many entries, and
    /// the same message id at the last position seen. Reads one message id.
    fn prefix_unchanged<S: Source + ?Sized>(
        &self,
        input: &SourceStep<'_, impl Harness, S>,
    ) -> Result<bool, Error> {
        if self.lineage.as_deref() != Some(input.lineage)
            || self.first != input.source.first()
            || input.source.len() < self.seen
        {
            return Ok(false);
        }
        let at = match self.seen.checked_sub(1) {
            Some(at) => input.source.mid_at_index(at)?,
            None => None,
        };
        Ok(at.as_deref() == self.last_mid.as_deref())
    }
    /// Record what this boundary saw. `last_mid` is read before the boundary commits,
    /// so a failed read can never leave a new plan behind an old cursor.
    fn cursor<S: Source + ?Sized>(
        &mut self,
        input: &SourceStep<'_, impl Harness, S>,
        last_mid: Option<String>,
    ) {
        self.lineage = Some(input.lineage.into());
        self.first = input.source.first();
        self.seen = input.source.len();
        self.last_mid = last_mid;
        self.tags = tags_key(input.tags);
    }
}
/// One engine owns a session's boundary cache. Entries within a lineage are
/// immutable; appends extend it, while reverts invalidate its retained cursor.
pub struct Engine {
    store: crate::retention::SessionStore,
    /// Counts every notice sequence number, so a restored store never reuses one.
    high_water: Arc<HighWater>,
    session: String,
    cache: Mutex<Cache>,
}
#[derive(Debug, PartialEq, Eq)]
pub enum Boundary {
    Initial,
    View {
        version: u64,
        plan: Plan,
        marker_due: Option<ViewCut>,
    },
}
pub struct NoticeInput<'a> {
    pub lineage: &'a str,
    pub descent: Option<super::notice::Descent<'a>>,
    pub through_ordinal: u64,
    pub message: &'a Value,
    pub est_tokens: u64,
    pub model: &'a str,
    pub window: Option<u64>,
    pub last_usage: Option<LastUsage>,
}
pub struct Step<'a, H> {
    pub lineage: &'a str,
    pub transcript: &'a [Transcript],
    /// How this step shows tag numbers, from the numbering the runner brought up to
    /// date with `transcript`.
    pub tags: TagRender<'a>,
    /// A provider change rebuilds request history, since signed reasoning is bound to
    /// the provider that produced it.
    pub provider: &'a str,
    pub harness: &'a H,
    pub signed_policy: SignedPolicy,
    pub revert_below: u64,
}
/// The same boundary inputs as [`Step`], with the lineage's entries read from a
/// [`Source`] instead of a complete slice.
pub struct SourceStep<'a, H, S: ?Sized> {
    pub lineage: &'a str,
    pub source: &'a S,
    pub tags: TagRender<'a>,
    pub provider: &'a str,
    pub harness: &'a H,
    pub signed_policy: SignedPolicy,
    pub revert_below: u64,
}
impl<'a, H> From<Step<'a, H>> for SourceStep<'a, H, [Transcript]> {
    fn from(step: Step<'a, H>) -> Self {
        Self {
            lineage: step.lineage,
            source: step.transcript,
            tags: step.tags,
            provider: step.provider,
            harness: step.harness,
            signed_policy: step.signed_policy,
            revert_below: step.revert_below,
        }
    }
}
/// The entries a boundary reads: the appended suffix, or every entry for a rebuild.
/// Each is read from the source at most once per boundary.
struct Reads<'s, S: ?Sized> {
    source: &'s S,
    all: Option<Cow<'s, [Transcript]>>,
    suffix: Option<(usize, Cow<'s, [Transcript]>)>,
}
impl<'s, S: Source + ?Sized> Reads<'s, S> {
    fn new(source: &'s S) -> Self {
        Self {
            source,
            all: None,
            suffix: None,
        }
    }
    fn all(&mut self) -> Result<&[Transcript], Error> {
        if self.all.is_none() {
            self.all = Some(self.source.rebuild_snapshot()?);
        }
        Ok(self.all.as_deref().expect("read above"))
    }
    fn from(&mut self, seen: usize) -> Result<&[Transcript], Error> {
        if self.all.is_none() && self.suffix.as_ref().is_none_or(|(at, _)| *at != seen) {
            self.suffix = Some((seen, self.source.suffix(seen)?));
        }
        Ok(match &self.all {
            Some(all) => &all[seen..],
            None => &self.suffix.as_ref().expect("read above").1,
        })
    }
}
/// Run a check whose callback cannot fail over a source that can: the first source
/// error is returned instead of the check's answer, and each ordinal is read once.
fn checked<S: Source + ?Sized, T: Clone, R>(
    source: &S,
    read: impl Fn(&S, u64) -> Result<Option<T>, Error>,
    check: impl FnOnce(&dyn Fn(u64) -> Option<T>) -> R,
) -> Result<R, Error> {
    let failed = RefCell::new(None);
    let memo = RefCell::new(HashMap::new());
    let lookup = |n: u64| -> Option<T> {
        if let Some(known) = memo.borrow().get(&n) {
            return Clone::clone(known);
        }
        match read(source, n) {
            Ok(found) => {
                memo.borrow_mut().insert(n, found.clone());
                found
            }
            Err(error) => {
                failed.borrow_mut().get_or_insert(error);
                None
            }
        }
    };
    let answer = check(&lookup);
    match failed.into_inner() {
        Some(error) => Err(error),
        None => Ok(answer),
    }
}
fn prefix<S: Source + ?Sized>(
    view: &CompactionView,
    input: &SourceStep<'_, impl Harness, S>,
) -> Result<bool, Error> {
    checked(
        input.source,
        |source, n| source.mid_at(n),
        |mid_at| view.check_prefix(input.lineage, mid_at).is_ok(),
    )
}
impl Engine {
    fn refresh_part_state(&self, cache: &mut Cache, lineage: &str) -> Result<(), Error> {
        if cache.lineage.as_deref() == Some(lineage) {
            return Ok(());
        }
        let strips = self.store.with_read(|conn| {
            let mut strips = HashSet::new();
            let mut query =
                conn.prepare("SELECT mid,part FROM runner_compaction_strip WHERE session=?1")?;
            let mut rows = query.query([&self.session])?;
            while let Some(row) = rows.next()? {
                strips.insert((row.get(0)?, row.get(1)?));
            }
            Ok(strips)
        })?;
        // Replacement committed before this lineage can be read. Only now discard
        // cached positional identities and load the transferred durable state.
        cache.strips = strips;
        cache.tag_edits.clear();
        Ok(())
    }
    pub fn applied_view(&self) -> Option<Arc<CompactionView>> {
        self.cache.lock().unwrap().applied.clone()
    }
    pub fn pending_version(&self) -> Option<u64> {
        self.cache.lock().unwrap().scalar.pending
    }

    pub fn staged_cut(&self) -> Option<(u64, ViewCut)> {
        let cache = self.cache.lock().unwrap();
        let staged = cache.staged_cut.as_ref()?;
        (cache.scalar.pending == Some(staged.view.view_version)).then(|| {
            (
                staged.view.view_version,
                staged.view.cut.clone().expect("staged cut"),
            )
        })
    }

    pub fn cut_commit(&self, version: u64, cut_id: &str) -> Result<CutCommit, Error> {
        let cache = self.cache.lock().unwrap();
        let staged = cache
            .staged_cut
            .as_ref()
            .filter(|staged| {
                cache.scalar.pending == Some(version)
                    && staged.view.view_version == version
                    && staged
                        .view
                        .cut
                        .as_ref()
                        .is_some_and(|cut| cut.cut_id == cut_id)
            })
            .ok_or_else(|| Error::Invalid("cut is not staged".into()))?;
        Ok(CutCommit {
            session: self.session.clone(),
            staged: staged.clone(),
        })
    }

    /// Publish the committed candidate to the cache while the caller still owns
    /// its lineage mutation guard. No fallible read separates the commit from
    /// this swap; the next boundary rebuilds the plan for the retained window.
    pub fn cut_committed(&self) -> Result<(), Error> {
        let mut cache = self.cache.lock().unwrap();
        let staged = cache
            .staged_cut
            .take()
            .ok_or_else(|| Error::Invalid("committed cut is not staged".into()))?;
        cache.scalar.high_water = cache.scalar.high_water.max(staged.view.view_version);
        cache.scalar.applied = Some(staged.view.view_version);
        cache.scalar.pending = None;
        cache.scalar.marker_done = true;
        cache.scalar.provider = Some(staged.provider);
        cache.applied = Some(staged.view);
        cache.pending = None;
        cache.strips.extend(staged.strips);
        cache.deferred.clear();
        cache.plan = None;
        cache.lineage = None;
        cache.seen = 0;
        cache.tag_edits.clear();
        Ok(())
    }
    pub fn marker_due(&self) -> Option<(u64, ViewCut)> {
        let cache = self.cache.lock().unwrap();
        if cache.scalar.marker_done {
            return None;
        }
        cache
            .applied
            .as_ref()
            .and_then(|view| view.cut.clone().map(|cut| (view.view_version, cut)))
    }
    pub fn has_pending_marker(&self) -> Result<bool, Error> {
        Ok(self
            .store
            .with_read(|conn| marker_pending(conn, &self.session))?)
    }
    /// Ensure the next notice is above a caller-proven pre-restore sequence.
    /// Pending outbox rows keep their IDs; recovery clears old-lineage rows first.
    pub fn raise_notice_floor(&self, floor: u64) -> Result<(), Error> {
        let mut cache = self.cache.lock().unwrap();
        let mut scalar = cache.scalar.clone();
        scalar.seq = scalar.seq.max(floor);
        self.store
            .with_conn_fenced(|conn| write_scalar(conn, &self.session, &scalar))?;
        cache.scalar = scalar;
        Ok(())
    }

    /// Stop rendering a lost view, so the caller can render its recorded Setup
    /// answer instead. Call only while no session request or bus intake can run;
    /// pair this with a fresh lineage ID and recovered tag/notice allocator floors.
    /// No revert event is emitted: losing state does not truncate the transcript.
    pub fn reset_after_state_loss(&self) -> Result<(), Error> {
        let mut cache = self.cache.lock().unwrap();
        let mut scalar = cache.scalar.clone();
        scalar.applied = None;
        scalar.pending = None;
        scalar.marker_done = false;
        self.store.with_conn_fenced(|conn| {
            for table in [
                "runner_compaction_applied",
                "runner_compaction_pending",
                "runner_compaction_strip",
                "runner_compaction_event",
                "runner_compaction_notice",
                "runner_compaction_notice_batch",
            ] {
                conn.execute(
                    &format!("DELETE FROM {table} WHERE session=?1"),
                    [&self.session],
                )?;
            }
            write_scalar(conn, &self.session, &scalar)
        })?;
        cache.scalar = scalar;
        cache.applied = None;
        cache.pending = None;
        cache.staged_cut = None;
        cache.plan = None;
        cache.strips.clear();
        cache.deferred.clear();
        cache.lineage = None;
        cache.tag_edits.clear();
        cache.index = Index::default();
        cache.seen = 0;
        Ok(())
    }

    /// Host classification is unavailable at open. The first boundary reconstructs
    /// the tagged plan with one full batched read; later boundaries visit the suffix.
    ///
    /// `high_water` is the store's handle from the open check, and must count
    /// [`crate::high_water::NOTICES`]. A session the store has no state for starts its
    /// notice sequence at the store's floor, which a scrub raises past every number a
    /// session unknown to the restored store could have published.
    pub fn open(
        store: Arc<SqliteStore>,
        high_water: Arc<HighWater>,
        session: &str,
    ) -> Result<Self, Error> {
        if !super::contract::notice::is_session_ref(session) {
            return Err(Error::Invalid("session_ref".into()));
        }
        if !high_water.has_family(crate::high_water::NOTICES.name) {
            return Err(Error::Invalid(
                "the high-water handle does not count compaction notices".into(),
            ));
        }
        let floor = high_water.floor(crate::high_water::NOTICES.name);
        if store.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
            return Err(Error::Invalid(
                "compaction schema is ahead of this binary".into(),
            ));
        }
        let store = crate::retention::SessionStore::open(store, session)?;
        let cache = store.with_read(|conn| {
            let scalar = read_scalar(conn, session)?.unwrap_or_else(|| Scalar {
                seq: floor,
                ..Scalar::default()
            });
            let applied = load_view(conn, session, "runner_compaction_applied")?;
            let pending = load_view(conn, session, "runner_compaction_pending")?;
            let mut strips = HashSet::new();
            let mut query =
                conn.prepare("SELECT mid,part FROM runner_compaction_strip WHERE session=?1")?;
            let mut rows = query.query([session])?;
            while let Some(row) = rows.next()? {
                strips.insert((row.get(0)?, row.get(1)?));
            }
            Ok(Cache {
                tag_edits: plan::TagEdits::default(),
                scalar,
                applied,
                pending,
                plan: None,
                index: Index::default(),
                strips,
                lineage: None,
                first: None,
                seen: 0,
                last_mid: None,
                tags: None,
                deferred: Vec::new(),
                staged_cut: None,
            })
        })?;
        Ok(Self {
            store,
            high_water,
            session: session.into(),
            cache: Mutex::new(cache),
        })
    }
    pub fn intake(
        &self,
        ready: &ViewReady,
        view: &CompactionView,
        lineage: &str,
        transcript: &[Transcript],
        revert_below: u64,
    ) -> Result<ViewDisposition, Error> {
        self.intake_from(ready, view, lineage, transcript, revert_below)
    }
    /// [`Self::intake`] over a [`Source`]: reads only the entries the view names as
    /// witnesses (its coverage end and each part edit's message).
    pub fn intake_from<S: Source + ?Sized>(
        &self,
        ready: &ViewReady,
        view: &CompactionView,
        lineage: &str,
        source: &S,
        revert_below: u64,
    ) -> Result<ViewDisposition, Error> {
        self.intake_window_from(ready, view, lineage, source, revert_below, 0)
    }

    /// Validate a runner window at its published lineage start, independently of
    /// which witness rows a source happens to hold.
    pub fn intake_window_from<S: Source + ?Sized>(
        &self,
        ready: &ViewReady,
        view: &CompactionView,
        lineage: &str,
        source: &S,
        revert_below: u64,
        first: u64,
    ) -> Result<ViewDisposition, Error> {
        if ready.session_ref != self.session {
            return Ok(ViewDisposition::Rejected(
                super::contract::view::ViewProblem::NotRequested,
            ));
        }
        let mut cache = self.cache.lock().unwrap();
        let mut scalar = cache.scalar.clone();
        let current = (scalar.high_water > 0).then_some(scalar.high_water);
        let outcome = checked(
            source,
            |source, n| Ok(source.entry_at(n)?.map(|e| e.contract_message())),
            |message_at| dispose_fetched(view, ready, current, lineage, first, message_at),
        )?;
        let stage = outcome == ViewDisposition::Apply
            && scalar.pending.is_none_or(|v| v < view.view_version);
        let json = stage.then(|| serde_json::to_string(view).expect("view is JSON"));
        self.store.with_conn_fenced(|conn| {
            match &outcome {
                ViewDisposition::Apply if stage=>{conn.execute("INSERT OR IGNORE INTO runner_compaction_view VALUES (?1,?2,?3)",params![self.session,view.view_version.to_string(),json])?;conn.execute("INSERT INTO runner_compaction_pending VALUES (?1,?2) ON CONFLICT(session) DO UPDATE SET version=excluded.version",params![self.session,view.view_version.to_string()])?;scalar.pending=Some(view.view_version);conn.execute("DELETE FROM runner_compaction_view WHERE session=?1 AND version!=COALESCE(?2,'') AND version!=COALESCE(?3,'')",params![self.session,scalar.applied.map(|n|n.to_string()),scalar.pending.map(|n|n.to_string())])?;},
                ViewDisposition::Discard if view.lineage_id==lineage=>discard(conn,&self.session,&mut scalar,view.view_version,revert_below)?,
                ViewDisposition::Refuse(reason)=>event(conn,&self.session,vec![Event::ViewRefused {view_version:view.view_version,reason:(*reason).into()}])?,_=>{}
            }
            if scalar!=cache.scalar {write_scalar(conn,&self.session,&scalar)?;}Ok(())
        })?;
        cache.scalar = scalar;
        if stage {
            cache.pending = Some(Arc::new(view.clone()));
            cache.staged_cut = None;
            cache.deferred.clear();
        }
        Ok(outcome)
    }
}

impl Engine {
    /// Setup's initial message is frozen for the session. Like an applied view,
    /// its tagged plan is cached, and only newly ingested entries extend it.
    pub fn prepare_initial(
        &self,
        input: Step<'_, impl Harness>,
        base: Plan,
    ) -> Result<Plan, Error> {
        self.prepare_initial_from(input.into(), base)
    }

    /// [`Self::prepare_initial`] over a [`Source`]: an unchanged prefix reads only the
    /// appended suffix; a rebuild reads every entry through the source's full snapshot.
    pub fn prepare_initial_from<S: Source + ?Sized>(
        &self,
        input: SourceStep<'_, impl Harness, S>,
        base: Plan,
    ) -> Result<Plan, Error> {
        let mut cache = self.cache.lock().unwrap();
        self.refresh_part_state(&mut cache, input.lineage)?;
        if cache.scalar.applied.is_some() {
            return Err(Error::Invalid(
                "use the applied view at this boundary".into(),
            ));
        }
        let tip = input.source.last_mid()?;
        let same = cache.prefix_unchanged(&input)?;
        let provider_change = cache.scalar.provider.as_deref() != Some(input.provider);
        let retag = cache.tags != tags_key(input.tags);
        let full = cache.plan.is_none() || !same || provider_change || retag;
        let mut reads = Reads::new(input.source);
        let entries = if full {
            reads.all()?
        } else {
            reads.from(cache.seen)?
        };
        let mut plan = if full {
            base
        } else {
            cache.plan.as_ref().unwrap().clone()
        };
        if full {
            plan.edits
                .retain(|e| !matches!(e, plan::Edit::PrependTag { .. }));
        }
        if retag {
            cache.tag_edits.clear();
        }
        let index = full.then(|| Index::new(&plan));
        let Cache {
            index: cached_index,
            tag_edits: reusable,
            ..
        } = &mut *cache;
        let index = index.as_ref().unwrap_or(cached_index);
        if let TagRender::Render(_) | TagRender::Off = input.tags {
            plan::append_tags(
                &mut plan,
                index,
                entries,
                input.tags.numbering(),
                input.harness,
                reusable,
            )
            .map_err(|reason| Error::Invalid(reason.into()))?;
        }
        let mut scalar = cache.scalar.clone();
        scalar.provider = Some(input.provider.into());
        self.store.with_conn_fenced(|conn| {
            check_part_lineage(conn, &self.session, input.lineage)?;
            if scalar != cache.scalar {
                write_scalar(conn, &self.session, &scalar)?;
            }
            Ok(())
        })?;
        cache.scalar = scalar;
        if full {
            cache.index = Index::new(&plan);
        }
        cache.plan = Some(plan.clone());
        cache.cursor(&input, tip);
        Ok(plan)
    }

    /// The cache is published only after the fenced transaction commits. A failed
    /// write cannot expose a plan that a restart would lose.
    pub fn step(&self, input: Step<'_, impl Harness>) -> Result<Boundary, Error> {
        self.step_from(input.into())
    }

    /// [`Self::step`] over a [`Source`]. An unchanged prefix under an unchanged view
    /// reads the appended suffix and single witness entries only; a rebuild (a newly
    /// applied view, a changed lineage, provider or numbering, or the first boundary
    /// after open) reads every entry through the source's full snapshot.
    pub fn step_from<S: Source + ?Sized>(
        &self,
        input: SourceStep<'_, impl Harness, S>,
    ) -> Result<Boundary, Error> {
        self.step_mode(input, CutMode::Apply)
    }

    /// Build a cut's candidate render without applying or acknowledging it.
    pub fn prepare_cuts_from<S: Source + ?Sized>(
        &self,
        input: SourceStep<'_, impl Harness, S>,
    ) -> Result<Boundary, Error> {
        self.step_mode(input, CutMode::Stage)
    }

    /// Ordinary steps keep the active view until the native cut commits.
    pub fn step_holding_cuts_from<S: Source + ?Sized>(
        &self,
        input: SourceStep<'_, impl Harness, S>,
    ) -> Result<Boundary, Error> {
        self.step_mode(input, CutMode::KeepCurrent)
    }

    fn step_mode<S: Source + ?Sized>(
        &self,
        input: SourceStep<'_, impl Harness, S>,
        cut_mode: CutMode,
    ) -> Result<Boundary, Error> {
        let mut cache = self.cache.lock().unwrap();
        self.refresh_part_state(&mut cache, input.lineage)?;
        let mut scalar = cache.scalar.clone();
        #[cfg(test)]
        let start = std::time::Instant::now();
        let tip = input.source.last_mid()?;
        let same = cache.prefix_unchanged(&input)?;
        let unchanged = cache.plan.is_some() && same;
        let invalid = match cache.applied.as_ref() {
            Some(view) if !unchanged => !prefix(view, &input)?,
            _ => false,
        };
        let provider_change = scalar.provider.as_deref() != Some(input.provider);
        let mut applied = if invalid { None } else { cache.applied.clone() };
        let mut pending = cache.pending.clone();
        let mut deferred = cache.deferred.clone();
        let mut reads = Reads::new(input.source);
        let retry = provider_change
            || input.signed_policy == SignedPolicy::RefuseKept
            || matches!(
                input.signed_policy,
                SignedPolicy::KeepCompletedDeferCurrent { at_ceiling: true }
            )
            || {
                // A deferred view retries once every turn it waited for has completed.
                let mut settled = true;
                for ordinal in &deferred {
                    if !input
                        .source
                        .entry_at(*ordinal)?
                        .is_none_or(|e| e.completed_turn)
                    {
                        settled = false;
                        break;
                    }
                }
                settled
            };
        let mut new_plan = None;
        let mut applying = false;
        let mut companion = false;
        let mut events = Vec::new();
        let mut pending_discard = None;
        if retry
            && !(cut_mode == CutMode::KeepCurrent
                && pending.as_ref().is_some_and(|v| v.cut.is_some()))
        {
            if let Some(view) = &pending {
                // Intake already checked the immutable payload with dispose_fetched.
                // At a boundary only the acknowledgement and transcript prefix can
                // have changed; do not rehash and reserialize a multi-MiB view.
                let disposition = if view.view_version <= scalar.high_water {
                    ViewDisposition::Stale
                } else if !prefix(view, &input)? {
                    ViewDisposition::Discard
                } else {
                    ViewDisposition::Apply
                };
                match disposition {
                    ViewDisposition::Apply => {
                        let previous = applied
                            .as_ref()
                            .map(|a| plan::preferred_plan(a))
                            .unwrap_or_default();
                        let transcript = reads.all()?;
                        match plan::build(plan::PlanInput {
                            transcript,
                            view,
                            previous: &previous,
                            harness: input.harness,
                            signed_policy: input.signed_policy,
                        }) {
                            PlanOutcome::Ready {
                                plan,
                                companion: extra,
                            } => {
                                new_plan = Some(plan);
                                applying = true;
                                companion = extra;
                                applied = Some(view.clone());
                                deferred.clear();
                            }
                            PlanOutcome::Deferred => {
                                events.push(Event::ViewDeferred {
                                    view_version: view.view_version,
                                    reason: "signed_reasoning".into(),
                                });
                                deferred = transcript
                                    .iter()
                                    .filter(|e| {
                                        !e.completed_turn
                                            && e.parts
                                                .iter()
                                                .any(|p| input.harness.is_signed_reasoning(p))
                                    })
                                    .map(|e| e.ordinal)
                                    .collect();
                            }
                            PlanOutcome::Refused(reason) => {
                                events.push(Event::ViewRefused {
                                    view_version: view.view_version,
                                    reason: reason.into(),
                                });
                                pending = None;
                                deferred.clear();
                            }
                        }
                    }
                    ViewDisposition::Discard => {
                        if view.lineage_id == input.lineage {
                            pending_discard = Some(view.view_version);
                        }
                        pending = None;
                        deferred.clear();
                    }
                    ViewDisposition::Refuse(reason) => {
                        events.push(Event::ViewRefused {
                            view_version: view.view_version,
                            reason: reason.into(),
                        });
                        pending = None;
                        deferred.clear();
                    }
                    _ => {
                        pending = None;
                        deferred.clear();
                    }
                }
            }
        }
        let retag = cache.tags != tags_key(input.tags);
        let full =
            applied.is_some() && (applying || invalid || !unchanged || provider_change || retag);
        let mut plan = if full {
            new_plan.unwrap_or_else(|| plan::preferred_plan(applied.as_ref().unwrap()))
        } else {
            cache.plan.clone().unwrap_or_default()
        };
        let mut strips = None;
        if applying {
            let transcript = reads.all()?;
            let mut retained = cache.strips.clone();
            if companion {
                let positions: std::collections::HashMap<_, _> =
                    transcript.iter().map(|e| (e.mid.as_str(), e)).collect();
                for edit in &plan.edits {
                    if let plan::Edit::RemovePart { mid, part } = edit {
                        if positions
                            .get(mid.as_str())
                            .and_then(|e| e.parts.iter().find(|p| p.key == *part))
                            .is_some_and(|p| input.harness.is_signed_reasoning(p))
                        {
                            retained.insert((mid.clone(), part.clone()));
                        }
                    }
                }
            }
            for edit in applied.as_ref().unwrap().edits().filter(|edit| edit.drop) {
                if plan::entry_at(transcript, edit.ordinal)
                    .and_then(|entry| entry.parts.iter().find(|part| part.key == edit.part))
                    .is_some_and(|part| input.harness.is_signed_reasoning(part))
                {
                    retained.insert((edit.mid.clone(), edit.part.clone()));
                }
            }
            companion |= !retained.is_empty();
            strips = Some(retained);
        }
        if full {
            plan::apply_strips(&mut plan, strips.as_ref().unwrap_or(&cache.strips));
            if let Some(numbering) = input.tags.numbering() {
                plan::render_drops(&mut plan, reads.all()?, numbering, input.harness);
            }
        }
        if retag {
            cache.tag_edits.clear();
        }
        let index = full.then(|| Index::new(&plan));
        #[cfg(test)]
        let build_ms = start.elapsed().as_secs_f64() * 1000.;
        #[cfg(test)]
        let tags_ms = start.elapsed().as_secs_f64() * 1000.;
        let entries = if full {
            reads.all()?
        } else if applied.is_some() {
            reads.from(cache.seen)?
        } else {
            &[]
        };
        let staging = applying
            && cut_mode == CutMode::Stage
            && applied.as_ref().is_some_and(|v| v.cut.is_some());
        let mut staged_tags = Default::default();
        let Cache {
            index: cached_index,
            tag_edits: reusable,
            ..
        } = &mut *cache;
        if let TagRender::Render(_) | TagRender::Off = input.tags {
            plan::append_tags(
                &mut plan,
                index.as_ref().unwrap_or(cached_index),
                entries,
                input.tags.numbering(),
                input.harness,
                if staging { &mut staged_tags } else { reusable },
            )
            .map_err(|reason| Error::Invalid(reason.into()))?;
        }
        if applying {
            let version = applied.as_ref().unwrap().view_version;
            scalar.high_water = version;
            scalar.applied = Some(version);
            scalar.pending = None;
            scalar.marker_done = false;
            pending = None;
            if companion {
                events.push(Event::ViewCompanion {
                    view_version: version,
                    edit: "strip_signed_reasoning".into(),
                });
            }
        }
        if invalid && !applying {
            scalar.applied = None;
        }
        scalar.pending = pending.as_ref().map(|view| view.view_version);
        scalar.provider = Some(input.provider.into());
        let new_strips: Vec<_> = strips
            .as_ref()
            .map(|s| s.difference(&cache.strips).cloned().collect())
            .unwrap_or_default();
        if staging {
            if self
                .store
                .with_read(|conn| marker_pending(conn, &self.session))?
            {
                return Err(Error::Invalid(
                    "publish pending marker notice before preparing another cut".into(),
                ));
            }
            let view = applied.expect("a staged cut has a view");
            cache.staged_cut = Some(StagedCut {
                view: view.clone(),
                provider: input.provider.into(),
                strips: new_strips,
                events,
            });
            return Ok(Boundary::View {
                version: view.view_version,
                plan,
                marker_due: view.cut.clone(),
            });
        }
        #[cfg(test)]
        let render_ms = start.elapsed().as_secs_f64() * 1000.;
        self.store.with_conn_fenced(|conn| {
            check_part_lineage(conn, &self.session, input.lineage)?;
            if (invalid || applying) && marker_pending(conn,&self.session)? {return Ok(Err(Error::Invalid("publish pending marker notice before changing its view".into())));}
            if invalid {let view=cache.applied.as_ref().unwrap();if view.lineage_id==input.lineage {discard(conn,&self.session,&mut scalar,view.view_version,input.revert_below)?;}conn.execute("DELETE FROM runner_compaction_applied WHERE session=?1",[&self.session])?;}
            if let Some(version)=pending_discard {discard(conn,&self.session,&mut scalar,version,input.revert_below)?;}
            if applying {conn.execute("INSERT INTO runner_compaction_applied SELECT session,version FROM runner_compaction_pending WHERE session=?1 ON CONFLICT(session) DO UPDATE SET version=excluded.version",[&self.session])?;}
            if scalar.pending!=cache.scalar.pending {conn.execute("DELETE FROM runner_compaction_pending WHERE session=?1",[&self.session])?;}
            let mut stmt=conn.prepare_cached("INSERT OR IGNORE INTO runner_compaction_strip VALUES (?1,?2,?3)")?;
            for (mid,part) in &new_strips {stmt.execute(params![self.session,mid,part])?;}
            for event_value in events {event(conn,&self.session,vec![event_value])?;}
            if scalar!=cache.scalar {write_scalar(conn,&self.session,&scalar)?;}
            Ok(Ok(()))
        })??;
        cache.scalar = scalar;
        #[cfg(test)]
        if input.source.len() >= 175_000 && full {
            eprintln!("full step phases ms: build={build_ms:.3}, tag_query={:.3}, render={:.3}, commit={:.3}",tags_ms-build_ms,render_ms-tags_ms,start.elapsed().as_secs_f64()*1000.-render_ms);
        }
        cache.applied = applied;
        cache.pending = pending;
        cache.deferred = deferred;
        if let Some(strips) = strips {
            cache.strips = strips;
        }
        if cache.applied.is_some() {
            if let Some(index) = index {
                cache.index = index;
            }
            cache.plan = Some(plan.clone());
            cache.cursor(&input, tip);
            let view = cache.applied.as_ref().unwrap();
            Ok(Boundary::View {
                version: view.view_version,
                plan,
                marker_due: if cache.scalar.marker_done {
                    None
                } else {
                    view.cut.clone()
                },
            })
        } else {
            if invalid || provider_change {
                cache.plan = None;
                cache.lineage = None;
                cache.seen = 0;
            }
            Ok(Boundary::Initial)
        }
    }
}

impl Engine {
    /// Erase every record of the session's views, strips, events and notices, for a
    /// session whose content is deleted. Consumes the engine: its cache describes them.
    pub fn erase(self) -> Result<(), Error> {
        self.store.erase(|conn| {
            for table in [
                "runner_compaction_state",
                "runner_compaction_view",
                "runner_compaction_applied",
                "runner_compaction_pending",
                "runner_compaction_strip",
                "runner_compaction_part_map",
                "runner_compaction_lineage",
                "runner_compaction_event",
                "runner_compaction_notice",
                "runner_compaction_notice_batch",
            ] {
                conn.execute(
                    &format!("DELETE FROM {table} WHERE session=?1"),
                    [&self.session],
                )?;
            }
            Ok(())
        })?;
        Ok(())
    }
    /// The view the next step renders, if one applied: its version and cut.
    pub fn applied(&self) -> Option<(u64, Option<ViewCut>)> {
        let cache = self.cache.lock().unwrap();
        cache
            .applied
            .as_ref()
            .map(|view| (view.view_version, view.cut.clone()))
    }
    /// A stored view that has not applied yet: it waits for the next step boundary.
    pub fn pending(&self) -> Option<(u64, Option<ViewCut>)> {
        let cache = self.cache.lock().unwrap();
        cache
            .pending
            .as_ref()
            .map(|view| (view.view_version, view.cut.clone()))
    }
    /// The highest view version this session has applied, discarded or refused.
    pub fn high_water(&self) -> u64 {
        self.cache.lock().unwrap().scalar.high_water
    }
    /// The sequence number of the newest recorded notice, 0 before the first.
    pub fn seq(&self) -> u64 {
        self.cache.lock().unwrap().scalar.seq
    }
    /// Continue notice numbering above `floor`, a sequence number a caller proved was
    /// already published. A bus deduplicates notices by id, so a reused number after
    /// lost records would make the new notice vanish as a duplicate.
    pub fn raise_seq(&self, floor: u64) -> Result<(), Error> {
        let mut cache = self.cache.lock().unwrap();
        if cache.scalar.seq >= floor {
            return Ok(());
        }
        let mut scalar = cache.scalar.clone();
        scalar.seq = floor;
        self.store
            .with_conn_fenced(|conn| write_scalar(conn, &self.session, &scalar))?;
        cache.scalar = scalar;
        Ok(())
    }
    pub fn marker_outcome(
        &self,
        version: u64,
        cut_id: &str,
        outcome: MarkerOutcome,
    ) -> Result<(), Error> {
        let mut cache = self.cache.lock().unwrap();
        if cache.applied.as_ref().is_none_or(|view| {
            view.view_version != version || view.cut.as_ref().is_none_or(|cut| cut.cut_id != cut_id)
        }) {
            return Err(Error::Invalid(
                "marker does not name the applied cut".into(),
            ));
        }
        let mut scalar = cache.scalar.clone();
        scalar.marker_done = outcome != MarkerOutcome::Deferred;
        self.store.with_conn_fenced(|conn| {
            event(
                conn,
                &self.session,
                vec![Event::MarkerOutcome {
                    outcome,
                    cut_id: cut_id.into(),
                }],
            )?;
            if scalar != cache.scalar {
                write_scalar(conn, &self.session, &scalar)?;
            }
            Ok(())
        })?;
        cache.scalar = scalar;
        Ok(())
    }
    pub fn queue_event(&self, event_value: Event, sent_ttl: bool) -> Result<(), Error> {
        if matches!(event_value, Event::TtlExpired) && !sent_ttl {
            return Err(Error::Invalid("unknown host TTL".into()));
        }
        Event::parse(&event_value.token()).map_err(|e| Error::Invalid(e.name()))?;
        if matches!(
            event_value,
            Event::MarkerOutcome { .. } | Event::ViewDiscarded(_)
        ) {
            return Err(Error::Invalid("use the marker/discard transition".into()));
        }
        self.store
            .with_conn_fenced(|conn| event(conn, &self.session, vec![event_value]))?;
        Ok(())
    }
    /// Headers, sequence and event consumption are committed together before the
    /// notice escapes. An unpublished notice retains identical bytes after reopen.
    pub fn record_notice(&self, input: NoticeInput<'_>) -> Result<AdvanceNotice, Error> {
        self.record_notice_inner(input, None, None, None, None)
    }

    /// The caller durably stages a batch ID before calling. A retry returns the
    /// recorded headers even after publication removed the outbox row.
    pub fn record_notice_once(
        &self,
        batch: &str,
        input: NoticeInput<'_>,
    ) -> Result<AdvanceNotice, Error> {
        self.record_notice_inner(input, Some(batch), None, None, None)
    }

    /// [`Self::record_notice_once`] for a caller that already compared the replaced
    /// lineage with this one and names their shared prefix itself, instead of handing
    /// over both complete lineages in `input.descent`. The descent is still announced
    /// only on the lineage's first notice.
    pub fn record_notice_once_descended(
        &self,
        batch: &str,
        input: NoticeInput<'_>,
        descends_from: Option<NoticeDescent>,
    ) -> Result<AdvanceNotice, Error> {
        if input.descent.is_some() {
            return Err(Error::Invalid(
                "name the descent either by lineages or by prefix, not both".into(),
            ));
        }
        self.record_notice_inner(input, Some(batch), descends_from, None, None)
    }

    /// Record a window lineage without treating its first ordinal as session start.
    pub fn record_window_notice(
        &self,
        batch: &str,
        input: NoticeInput<'_>,
        descends_from: Option<NoticeDescent>,
        first: u64,
    ) -> Result<AdvanceNotice, Error> {
        if input.descent.is_some() {
            return Err(Error::Invalid(
                "window descent must name its saved prefix".into(),
            ));
        }
        self.record_notice_inner(input, Some(batch), descends_from, Some(first), None)
    }

    /// Record a digest prepared before a cut, without reading or hashing its possibly
    /// large tip message while the host's model hook is paused.
    pub fn record_window_notice_digest(
        &self,
        batch: &str,
        input: NoticeInput<'_>,
        first: u64,
        digest: &str,
    ) -> Result<AdvanceNotice, Error> {
        self.record_cut_window_notice(batch, input, first, digest, None)
    }

    pub fn record_cut_window_notice(
        &self,
        batch: &str,
        input: NoticeInput<'_>,
        first: u64,
        digest: &str,
        descent: Option<NoticeDescent>,
    ) -> Result<AdvanceNotice, Error> {
        if input.descent.is_some() {
            return Err(Error::Invalid(
                "a prepared notice already fixes its digest".into(),
            ));
        }
        self.record_notice_inner(input, Some(batch), descent, Some(first), Some(digest))
    }

    /// Pending events can require an announcement without any new transcript entry.
    pub fn notice_due(&self) -> Result<bool, Error> {
        Ok(self.store.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM runner_compaction_event WHERE session=?1)",
                [&self.session],
                |r| r.get(0),
            )
        })?)
    }

    fn record_notice_inner(
        &self,
        input: NoticeInput<'_>,
        batch: Option<&str>,
        descended: Option<NoticeDescent>,
        first: Option<u64>,
        digest: Option<&str>,
    ) -> Result<AdvanceNotice, Error> {
        let through_digest = digest
            .map(str::to_owned)
            .unwrap_or_else(|| super::notice::message_digest(input.message));
        let mut cache = self.cache.lock().unwrap();
        let mut scalar = cache.scalar.clone();
        let mut uncounted = None;
        let result=self.store.with_conn_fenced(|conn| {
            if let Some(batch) = batch {
                let headers: Option<String> = conn.query_row("SELECT headers FROM runner_compaction_notice_batch WHERE session=?1 AND batch=?2", params![self.session,batch], |r| r.get(0)).optional()?;
                if let Some(headers) = headers {
                    let headers = serde_json::from_str(&headers).map_err(sql_json)?;
                    return Ok(AdvanceNotice::from_headers(&headers).map_err(|e| Error::Invalid(e.name())));
                }
                // A stale service snapshot may lose its staged batch ID. Reuse the
                // previous notice for the same lineage and transcript tip only when
                // no events are pending. Marker-only changes leave pending events,
                // so they never qualify for this fallback.
                let pending: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM runner_compaction_event WHERE session=?1)", [&self.session], |r| r.get(0))?;
                let previous: Option<String> = conn.query_row("SELECT headers FROM runner_compaction_notice_batch WHERE session=?1 ORDER BY rowid DESC LIMIT 1", [&self.session], |r| r.get(0)).optional()?;
                if !pending {
                    if let Some(headers) = previous {
                        let parsed = serde_json::from_str(&headers).map_err(sql_json)?;
                        let notice = AdvanceNotice::from_headers(&parsed).map_err(|_| rusqlite::Error::InvalidQuery)?;
                        if notice.lineage_id == input.lineage && notice.through_ordinal == input.through_ordinal && notice.through_digest == through_digest {
                            conn.execute("INSERT INTO runner_compaction_notice_batch VALUES (?1,?2,?3)", params![self.session,batch,headers])?;
                            return Ok(Ok(notice));
                        }
                    }
                }
            }
            let Some(seq) = scalar.seq.checked_add(1) else {return Ok(Err(Error::Invalid("notice sequence exhausted".into())));};
            scalar.seq = seq;
            let mut notice = AdvanceNotice::new(
                &self.session,
                scalar.seq,
                input.lineage,
                input.through_ordinal,
                through_digest.clone(),
                input.est_tokens,
                input.model,
            );
            let noticed:bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM runner_compaction_lineage WHERE session=?1 AND lineage=?2)",params![self.session,input.lineage],|r|r.get(0))?;
            notice.first_ordinal = first;
            if !noticed {if let Some(descent)=input.descent {notice.descends_from=super::notice::shared_prefix(descent.lineage_id,descent.old,descent.new);} else if descended.is_some() {notice.descends_from=descended.clone();}}
            notice.window=input.window;notice.last_usage=input.last_usage;notice.applied_view_version=scalar.applied;
            if let Err(error)=AdvanceNotice::from_headers(&notice.to_headers()) {return Ok(Err(Error::Invalid(error.name())));}
            let mut query=conn.prepare("SELECT id,tokens FROM runner_compaction_event WHERE session=?1 ORDER BY id")?;
            let mut rows=query.query([&self.session])?;let mut consumed=Vec::new();
            while let Some(row)=rows.next()? {
                let id:i64=row.get(0)?;let tokens:String=row.get(1)?;
                let group:Vec<String>=serde_json::from_str(&tokens).map_err(sql_json)?;let mut candidate=notice.clone();
                for token in group {let event_value=Event::parse(&token).expect("validated durable event");if !candidate.events.contains(&event_value) {candidate.events.push(event_value);}}
                if AdvanceNotice::from_headers(&candidate.to_headers()).is_err() {if consumed.is_empty() {return Ok(Err(Error::Invalid("pending event cannot fit this notice".into())));}break;}
                notice=candidate;consumed.push(id);
            }
            drop(rows);drop(query);
            for id in consumed {conn.execute("DELETE FROM runner_compaction_event WHERE id=?1",[id])?;}
            conn.execute("INSERT OR IGNORE INTO runner_compaction_lineage VALUES (?1,?2)",params![self.session,input.lineage])?;
            // Counted before the notice row is written and before the commit; a refusal
            // rolls the whole notice back, events included.
            if let Err(error) = self.high_water.admit(conn, crate::high_water::NOTICES.name, 1) {
                uncounted = Some(error);
                return Err(rusqlite::Error::InvalidQuery);
            }
            conn.execute("INSERT INTO runner_compaction_notice VALUES (?1,?2,?3)",params![self.session,scalar.seq.to_string(),serde_json::to_string(&notice.to_headers()).map_err(sql_json)?])?;
            if let Some(batch) = batch {
                conn.execute("INSERT INTO runner_compaction_notice_batch VALUES (?1,?2,?3)", params![self.session,batch,serde_json::to_string(&notice.to_headers()).map_err(sql_json)?])?;
            }
            write_scalar(conn,&self.session,&scalar)?;Ok(Ok(notice))
        });
        if let Some(error) = uncounted {
            return Err(Error::HighWater(error));
        }
        let result = result??;
        cache.scalar = scalar;
        Ok(result)
    }
    pub fn unpublished(&self) -> Result<Vec<AdvanceNotice>, Error> {
        let headers: Vec<String> = self.store.with_read(|conn| {
            let mut query = conn.prepare(
                "SELECT headers FROM runner_compaction_notice WHERE session=?1 ORDER BY rowid",
            )?;
            let rows = query.query_map([&self.session], |r| r.get(0))?;
            rows.collect()
        })?;
        headers
            .into_iter()
            .map(|json| {
                let headers: BTreeMap<String, String> =
                    serde_json::from_str(&json).map_err(|e| Error::Invalid(e.to_string()))?;
                AdvanceNotice::from_headers(&headers).map_err(|e| Error::Invalid(e.name()))
            })
            .collect()
    }
    pub fn published(&self, seq: u64) -> Result<(), Error> {
        self.store.with_conn_fenced(|conn| {
            conn.execute(
                "DELETE FROM runner_compaction_notice WHERE session=?1 AND seq=?2",
                params![self.session, seq.to_string()],
            )?;
            Ok(())
        })?;
        Ok(())
    }
}
