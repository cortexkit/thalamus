//! The runner's side of one session's asynchronous compaction, in the module: Setup,
//! tags at ingest, advance notices, fetched views, the step boundary's rides and
//! ceiling, and the record of OpenCode's native marker.
//!
//! The views engine in runner-core owns every durable view decision. This service
//! owns the transport (provider routes and the bus) and the OpenCode adaptation, and
//! the runner serializes every call for a session under that session's lock.
use super::{
    client::{Client, Error as ClientError},
    contract::{
        ceiling::CeilingPolicy,
        lineage::MessageRef,
        message::CompactionMessage,
        notice::{LastUsage, ViewReady},
        ride::{Overflow as RideOverflow, RideAnswer, RideCause, RideRequest},
        setup::SetupRequest,
        view::{CompactionView, ViewDisposition, ViewGetAnswer, ViewGetRequest},
    },
    opencode::{self, Overflow, WrittenMarker},
    publisher,
    source::{EntrySource, LineageFacts},
};
use crate::bridge::shim::Edit as ShimEdit;
use cortexkit_role_llm_runner::errors::ContextCeilingDetail;
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use thalamus_runner_core::compaction::{
    contract::notice::NoticeDescent,
    notice::message_digest,
    rides::{Action, Clock as RideClock, Machine, RideCall, Waiting},
    Boundary, Edit, Engine, NoticeInput, Plan, SignedPolicy, SourceStep, TagRender,
};
use thalamus_runner_core::computed::{Basis, Numbering, Tagger};
use thalamus_runner_core::TagStore;

pub const NAMESPACE: &str = "harness_compaction";
pub const MIGRATION_VERSION: u32 = 2;
pub(crate) const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        statements: "CREATE TABLE harness_compaction_state (
        session_ref TEXT PRIMARY KEY, state TEXT NOT NULL
    );",
    },
    Migration {
        version: 2,
        statements: "CREATE TABLE harness_compaction_setup (
        session_ref TEXT NOT NULL, lineage TEXT NOT NULL, request_id TEXT NOT NULL,
        request BLOB NOT NULL, receipt BLOB, PRIMARY KEY(session_ref,lineage)
    );",
    },
];

/// How long Setup and `view.get` may take before they count as unavailable.
pub const SETUP_BUDGET: Duration = Duration::from_secs(20);
pub const VIEW_GET_BUDGET: Duration = Duration::from_secs(10);
/// The model step's own work besides a ceiling hold: the shim's base budget.
pub const STEP_BASE_MS: u64 = 30_000;
/// A ceiling hold re-checks for a newly delivered view this often.
const HOLD_POLL: Duration = Duration::from_millis(250);
/// When the runner itself finds its tag records behind its session record, numbering
/// restarts this far above the recorded floor: a read or a step can expose higher
/// numbers before the floor is next recorded.
pub const LOST_TAG_JUMP: u64 = 1 << 16;

/// The plan's compaction item and the plan members Setup passes verbatim.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Item {
    pub provider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset: Option<String>,
    #[serde(default)]
    pub params: Map<String, Value>,
    #[serde(default)]
    pub composition: Map<String, Value>,
    #[serde(default)]
    pub render_tags: bool,
}

/// The Setup failure reason for a checkpoint that lacks `message_count` or `head_cut`.
pub const MESSAGE_CHECKPOINT_INCOMPLETE: &str = "message_checkpoint_incomplete";

/// Setup's recorded answer: frozen for the session once recorded.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Setup {
    pub initial: CompactionMessage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_ttl: Option<super::contract::cache_ttl::CacheTtl>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ceiling: Option<CeilingPolicy>,
    /// For a session moved from standalone Magic Context: the adoption cut its Setup
    /// checkpoint certified (llm-runner §4.3, §9.6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adoption: Option<Adoption>,
    /// A prepared view the provider published instead of sending it with Setup, because
    /// it would not fit one reply. While it is due, `initial` is never rendered: every
    /// model step first fetches and applies it, or is refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_due: Option<ViewDue>,
    /// A first view the provider promised by version only, to publish after the
    /// runner's first notice for this Setup (it builds it live from that history). It is
    /// held exactly as a due view is: `initial` is never rendered while it is outstanding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_pending: Option<ViewPending>,
}

impl Setup {
    /// The view this Setup requires before any model call, if any.
    pub(crate) fn first_view(&self) -> Option<FirstView> {
        self.view_due
            .as_ref()
            .map(|due| FirstView {
                version: due.version,
                digest: Some(due.digest.clone()),
            })
            .or_else(|| {
                self.view_pending.as_ref().map(|pending| FirstView {
                    version: pending.version,
                    digest: None,
                })
            })
    }
}

/// A view a Setup answer said must be applied before any model call: one already
/// published (`view_due`, compared with the digest Setup announced) or one promised by
/// version (`view_pending`, whose digest nobody announced). Either way the view's own
/// digest is checked, and a promised view must also be this session's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FirstView {
    pub version: u64,
    pub digest: Option<String>,
}

/// The view a Setup answer named as due or pending, and the run-ending reason when it
/// does not apply.
pub use super::contract::setup::{ViewDue, ViewPending, VIEW_DUE_UNAPPLIED};

/// How long a model step waits for a due view to be fetched and applied. Setup asks the
/// provider for due views with this bound, so it never names one the runner would not
/// wait for.
pub const VIEW_DUE_MAX_MS: u64 = 30_000;

fn due_applied(engine: &Engine, due: &FirstView) -> bool {
    engine
        .applied()
        .is_some_and(|(version, _)| version >= due.version)
}

/// Fetch the view a Setup named as due or pending, bounded by [`VIEW_DUE_MAX_MS`]. A
/// failed fetch is logged and answers `None`.
pub(crate) async fn fetch_due_view(
    session_ref: &str,
    client: &Client,
    due: &FirstView,
) -> Option<CompactionView> {
    match client
        .view(
            &ViewGetRequest::new(session_ref, due.version),
            Duration::from_millis(VIEW_DUE_MAX_MS),
        )
        .await
    {
        Ok(ViewGetAnswer::View { view, .. }) => Some(view),
        other => {
            let fetched = if other.is_ok() {
                "refused"
            } else {
                "unavailable"
            };
            tracing::warn!(target: "compaction", session = session_ref, version = due.version,
                fetched, "the view Setup named as due was not fetched");
            None
        }
    }
}

/// A moved session's adoption cut: its lineage starts at `message_count`, and
/// `session.head.cut` reports `head_cut`, the last message the move folded.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Adoption {
    pub message_count: u64,
    pub head_cut: cortexkit_role_llm_runner::read::HeadCut,
}

/// What the runner's own session record keeps about compaction. It lives beside the
/// transcript, outside this service's tables, so a lost or scrubbed tag store or view
/// store is detectable against it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionCompaction {
    pub item: Item,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup: Option<Setup>,
    /// The highest tag number this session is known to have exposed.
    #[serde(default)]
    pub tag_floor: u64,
    /// The highest view version this session is known to have applied.
    #[serde(default)]
    pub applied_floor: u64,
    /// The sequence number of the newest notice this session is known to have recorded.
    #[serde(default)]
    pub notice_floor: u64,
}

/// What a caller proved was published for a session before its runner records were
/// lost or rolled back: the highest tag number, the highest notice sequence number and
/// the highest lineage generation. The session continues strictly above each one, so
/// no tag, notice id or lineage id seen before the loss is ever issued again. There is
/// deliberately no default: every floor must come from evidence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LostFloors {
    pub tag: u64,
    pub notice_seq: u64,
    pub lineage_generation: u64,
}

/// A refused or failed Setup: how the run that needed it ends.
/// A Setup the provider refused as invalid (`invalid_params`). The same request would be
/// refused again, so the refusal is final for this lineage and the request is not sent
/// again; the lineage keeps the refusal as its Setup outcome.
pub(crate) const SETUP_REFUSED_BY_PROVIDER: &str = "provider_refused";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SetupFailure {
    /// The role code: the refusal's code, or `compaction_unavailable`.
    pub code: String,
    pub reason: String,
    pub provider_code: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct State {
    /// The lineage the counters below count in.
    #[serde(default)]
    lineage: Option<String>,
    /// Entries whose tags are assigned, and entries a notice has announced.
    #[serde(default)]
    tagged: u64,
    #[serde(default)]
    noticed: u64,
    /// Saved before notice creation and cleared together with advancing `noticed`.
    /// A crash after the core commits the notice leaves the ID available for retry.
    #[serde(default)]
    notice_batch: Option<NoticeBatch>,
    #[serde(default)]
    window: Option<u64>,
    #[serde(default)]
    output: Option<u64>,
    /// The model of the last step that reached the boundary.
    #[serde(default)]
    step_model: Option<String>,
    #[serde(default)]
    cache_ttl: Option<super::contract::cache_ttl::CacheTtl>,
    #[serde(default)]
    cache_ttl_initialized: bool,
    #[serde(default)]
    ttl_view_version: Option<u64>,
    #[serde(default)]
    overflow: Option<OverflowHold>,
    #[serde(default)]
    ceiling: Option<ContextCeilingDetail>,
    #[serde(default)]
    marker: Option<MarkerRecord>,
    #[serde(default)]
    pending_cut_notice: Option<PendingCutNotice>,
    /// Why the last model step was refused, until a step goes out again. OpenCode
    /// records nothing for a refused step, so the runner ends the run from this.
    #[serde(default)]
    refused_step: Option<StepRefusal>,
    /// The message-text estimate the last request went out under, and how many
    /// entries it held: the provider's measured usage for that request then shows
    /// what the estimate leaves out.
    #[serde(default)]
    sent: Option<Sent>,
    /// Tokens a request carries beyond its message text (the system prompt, tool
    /// definitions, message framing), learned from the provider's measured usage.
    /// Added to every estimate, so the ceiling and every notice's `est_tokens` see the
    /// request the provider sees. `None` until the first measured response: until then
    /// estimates count message text only.
    #[serde(default)]
    overhead: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct NoticeBatch {
    id: String,
    entries: usize,
}

/// A model step the module refused, or one that started and never returned, and the
/// run it belonged to. Only that run may end from it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepRefusal {
    pub run_id: String,
    pub reason: String,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct Sent {
    text_tokens: u64,
    entries: u64,
}

impl State {
    fn observe_view_ttl(&mut self, ttl: &super::contract::cache_ttl::CacheTtl) {
        if self
            .step_model
            .as_deref()
            .is_none_or(|model| model == ttl.model)
        {
            self.cache_ttl = Some(ttl.clone());
            self.cache_ttl_initialized = true;
        }
    }

    /// The estimated size of a request whose message text comes to `text_tokens`.
    fn request_size(&self, text_tokens: u64) -> u64 {
        text_tokens.saturating_add(self.overhead.unwrap_or(0))
    }
}

/// A provider refused the last request as too large while the view `version` was
/// rendered; the next step pauses until a newer view applies or the wait ends.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct OverflowHold {
    overflow: Overflow,
    version: Option<u64>,
    ordinal: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MarkerRecord {
    pub cut_id: String,
    pub version: u64,
    pub written: WrittenMarker,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct CutNotice {
    batch: String,
    lineage: String,
    through: u64,
    digest: String,
    first: u64,
    model: String,
    estimate: u64,
    window: Option<u64>,
    usage: Option<(u64, u64, u64, u64)>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PendingCutNotice {
    lineage: String,
    notice: CutNotice,
}

pub(crate) struct NativeCutCommit {
    engine: Arc<Engine>,
    view: thalamus_runner_core::compaction::store::CutCommit,
    session: String,
    state: String,
}

impl NativeCutCommit {
    pub(crate) fn write(&self, conn: &rusqlite::Connection) -> rusqlite::Result<()> {
        self.view.write(conn)?;
        conn.execute("INSERT INTO harness_compaction_state(session_ref,state) VALUES(?1,?2) ON CONFLICT(session_ref) DO UPDATE SET state=excluded.state", params![self.session,self.state])?;
        Ok(())
    }

    pub(crate) fn committed(&self) -> Result<(), crate::Error> {
        self.engine.cut_committed().map_err(store_error)
    }
}

/// Session project attribution travels with its folder on every provider bind.
#[derive(Clone, Copy)]
pub struct Project<'a> {
    pub root: &'a str,
    pub id: Option<&'a str>,
    /// The session's scope. When present, the route opens under it and the provider
    /// gets the session's project from that scope; without one (plan admission, before
    /// a session exists) the route is module-level.
    pub scope: Option<&'a crate::management::SessionScope>,
}

/// The provider route a session's provider is reached on.
pub trait Routes: Send + Sync {
    fn client(&self, provider: &str, project: Project<'_>) -> Client;
}

impl Compaction {
    /// A module-level route to `provider` for `project`, the one Setup uses; step-transform
    /// providers are reached on it too.
    pub(crate) fn provider_client(&self, provider: &str, project: Project<'_>) -> Client {
        self.routes.client(provider, project)
    }
}

/// What a model step renders: the shim's view version and the edits it applies.
#[derive(Clone, Debug, PartialEq)]
pub struct Rendered {
    pub version: u64,
    pub edits: Vec<ShimEdit>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum StepOutcome {
    Send(Rendered),
    /// The run ends `context_ceiling` with this detail; nothing is sent.
    Ceiling(ContextCeilingDetail),
    /// The view could not be rendered; the shim refuses the model call.
    Unavailable(&'static str),
}

/// One session's transcript as the runner stores it: its lineage and a source for each
/// entry's first-seen host message, in ordinal order.
#[derive(Clone, Copy)]
pub struct Lineage<'a> {
    pub session_ref: &'a str,
    pub lineage: &'a str,
    pub source: &'a dyn EntrySource,
    /// Whether the session's frozen plan renders tags: only then are parts numbered.
    pub render_tags: bool,
    /// The model the host runs the session's prompts with, as `(provider, model)`,
    /// when the host named one. It stands for the step's model until a user message
    /// records its own.
    pub model: Option<(&'a str, &'a str)>,
}

/// The lineage a session left when the host's history changed, and how many leading
/// entries it shares, unchanged, with the lineage that replaced it.
pub struct Transition<'a> {
    pub from: &'a str,
    pub kept: u64,
    pub descent: Option<NoticeDescent>,
}

impl Lineage<'_> {
    fn count(&self) -> u64 {
        self.source.len() as u64
    }

    /// The next step's `(provider, provider/model)` given the facts of the entries it
    /// covers: the newest user message's model, else the session's. A session with
    /// neither has no model a provider could be told about, so the caller refuses
    /// instead of naming a placeholder.
    fn step_model(&self, facts: &LineageFacts) -> Result<(String, String), crate::Error> {
        facts
            .model
            .clone()
            .or_else(|| {
                self.model
                    .map(|(provider, model)| (provider.to_owned(), format!("{provider}/{model}")))
            })
            .ok_or_else(|| "session_model_unknown".into())
    }
}

pub struct Compaction {
    high_water: Arc<thalamus_high_water::HighWater>,
    store: Arc<SqliteStore>,
    tags: TagStore,
    /// Each session's numbering, kept between steps so an append numbers only the
    /// new entries' parts.
    taggers: Mutex<HashMap<String, SessionTags>>,
    cut_taggers: Mutex<HashMap<String, (String, SessionTags)>>,
    engines: Mutex<HashMap<String, Arc<Engine>>>,
    publishers: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    routes: Arc<dyn Routes>,
    bus: Arc<dyn publisher::Bus>,
    holds: Mutex<HashMap<String, Waiting>>,
    described: Mutex<std::collections::HashSet<String>>,
    clock: crate::runner::Clock,
}

/// One session's numbering state kept in memory: the parts of the entries read so far
/// on one lineage and anchor, and the numbering over them.
#[derive(Default)]
struct SessionTags {
    basis: Option<Basis>,
    /// How many entries `stream` holds.
    entries: u64,
    stream: opencode::NumberingStream,
    tagger: Tagger,
    /// How many entries the tagger's head numbers: behind `entries` only while a
    /// renumbering waits for the next step boundary.
    covered: u64,
}

fn store_error(error: impl std::fmt::Display) -> crate::Error {
    error.to_string().into()
}

/// The Setup request's session-level inputs.
pub struct SetupInput<'a> {
    pub descends_from: Option<&'a super::contract::lineage::DescendsFrom>,
    pub session_ref: &'a str,
    /// The native harness stored with the session (`opencode` or `pi`): Setup names it,
    /// and it picks the serializer profile the provider decodes entries with.
    pub harness: &'a str,
    pub session: &'a str,
    pub project: Project<'a>,
    pub model: &'a str,
    pub variant: Option<&'a str>,
    pub lineage: Option<&'a str>,
    pub newest: Option<MessageRef>,
}

pub(crate) struct PreparedSetup {
    answer: super::contract::setup::SetupAnswer,
    session_ref: String,
    model: String,
    had_setup: bool,
    ttl_view_version: Option<u64>,
}

// The full envelope is authoritative across a crash. Caching only request_id
// would still let a retry rebuild changed timestamps, model details or params.
struct SetupIntent {
    request_id: String,
    request: Vec<u8>,
    receipt: Option<Vec<u8>>,
}

fn check_setup_generation(
    tx: &rusqlite::Transaction<'_>,
    session: &str,
    generation: u64,
) -> rusqlite::Result<()> {
    // Capture the lifetime under the runner guard, before external work. A late
    // provider response must not recreate erased data for a retired lifetime.
    let (current, retired) = tx
        .query_row(
            "SELECT generation,retired FROM runner_retention WHERE session=?1",
            [session],
            |row| Ok((row.get::<_, u64>(0)?, row.get::<_, bool>(1)?)),
        )
        .optional()?
        .unwrap_or((0, false));
    if current != generation || retired {
        return Err(rusqlite::Error::InvalidParameterName(
            "retired session writer".into(),
        ));
    }
    Ok(())
}

pub(crate) struct FetchedRewrite {
    view: Option<CompactionView>,
    ttl: Option<super::contract::cache_ttl::CacheTtl>,
}

/// The ride machine's clock: milliseconds on the runtime's monotonic clock, so a
/// paused test clock drives holds exactly.
struct Monotonic(tokio::time::Instant);
impl RideClock for Monotonic {
    fn now_ms(&self) -> u64 {
        self.0.elapsed().as_millis() as u64
    }
    fn sleep_until(&self, deadline_ms: u64) -> impl std::future::Future<Output = ()> {
        tokio::time::sleep_until(self.0 + Duration::from_millis(deadline_ms))
    }
}

/// A ceiling ride; `held` is the view version the hold began with, so the ride asks
/// for a newer one.
struct Ride<'a> {
    client: &'a Client,
    held: Option<u64>,
}
impl RideCall for Ride<'_> {
    async fn call(&self, request: RideRequest) -> Result<RideAnswer, ()> {
        self.client
            .ride_logged(&request, self.held)
            .await
            .map_err(|_| ())
    }
}

struct RewriteCall<'a> {
    client: &'a Client,
    /// The newest view version the session holds when the rewrite ride is sent.
    held: Option<u64>,
    ttl: Mutex<Option<super::contract::cache_ttl::CacheTtl>>,
}
impl RideCall for RewriteCall<'_> {
    async fn call(&self, request: RideRequest) -> Result<RideAnswer, ()> {
        let answer = self
            .client
            .ride_logged(&request, self.held)
            .await
            .map_err(|_| ())?;
        *self.ttl.lock().map_err(|_| ())? = answer.cache_ttl().cloned();
        Ok(answer)
    }
}

/// Only plan-owned text contributes to surface changes. The host prefix is frozen
/// per lineage and model, whose changes already rebuild the prompt cache.
pub(crate) fn system_digest(system: Option<&str>) -> String {
    use sha2::{Digest, Sha256};
    format!(
        "{:x}",
        Sha256::digest(system.unwrap_or_default().as_bytes())
    )
}

/// The plan Setup's initial message renders as: its replacement in place of its range.
fn initial_plan(initial: &CompactionMessage, first: u64) -> Plan {
    let mut plan = Plan::default();
    if !initial.replacement.is_empty() || initial.range.from < initial.range.to {
        plan.edits.push(Edit::ReplaceRange {
            from: initial.range.from.max(first),
            to: initial.range.to.max(first),
            bytes: Value::Array(initial.replacement.clone()).to_string(),
        });
    }
    plan
}

/// A version that changes whenever the rendered edits do, within the integers the
/// shim's JavaScript decodes exactly.
fn rendered_version(edits: &[ShimEdit]) -> u64 {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(serde_json::to_vec(edits).expect("edits are JSON"));
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest[..8]);
    (u64::from_be_bytes(bytes) & ((1 << 53) - 1)).max(1)
}

fn render_marker(
    engine: &Engine,
    prior: Option<&MarkerRecord>,
    preparing: bool,
) -> Option<opencode::WrittenMarker> {
    let mut marker = prior.map(|record| record.written.clone());
    if let Some((_, cut)) = preparing
        .then(|| engine.staged_cut())
        .flatten()
        .or_else(|| {
            engine
                .applied()
                .and_then(|(version, cut)| cut.map(|cut| (version, cut)))
        })
    {
        if marker
            .as_ref()
            .is_none_or(|marker| marker.through_ordinal < cut.through_ordinal)
        {
            // A prepared view can fold its prefix before the paused hook installs
            // the native pair. These IDs are never published as a written marker.
            marker = Some(opencode::WrittenMarker {
                through_ordinal: cut.through_ordinal,
                compaction_mid: String::new(),
                summary_mid: String::new(),
                tail_mid: None,
            });
        }
    }
    marker
}

impl Compaction {
    /// Render the active view without exposing a cut that has only been prepared.
    pub(crate) fn window_view(
        &self,
        lin: Lineage<'_>,
        record: &mut SessionCompaction,
    ) -> Result<Rendered, crate::Error> {
        self.render_window(lin, record, false)
    }

    pub(crate) fn prepare_window_view(
        &self,
        lin: Lineage<'_>,
        record: &mut SessionCompaction,
    ) -> Result<Rendered, crate::Error> {
        self.render_window(lin, record, true)
    }

    fn render_window(
        &self,
        lin: Lineage<'_>,
        record: &mut SessionCompaction,
        preparing: bool,
    ) -> Result<Rendered, crate::Error> {
        let setup = record.setup.as_ref().ok_or("compaction_setup_missing")?;
        let engine = self.engine(lin.session_ref)?;
        let facts = lin.source.facts(lin.count())?;
        let (provider, _) = lin.step_model(&facts)?;
        let (plan, version) = self.boundary(&engine, &lin, setup, &provider, preparing)?;
        let mut state = self.state(lin.session_ref)?;
        if let Some(view) = engine.applied_view() {
            if state.ttl_view_version.is_none_or(|v| v < view.view_version) {
                if let Some(ttl) = &view.cache_ttl {
                    state.observe_view_ttl(ttl);
                }
                state.ttl_view_version = Some(view.view_version);
                self.put_state(lin.session_ref, &state)?;
            }
        }
        let marker = render_marker(&engine, state.marker.as_ref(), preparing);
        let edits = lin.source.render(&plan, marker.as_ref())??;
        #[cfg(feature = "runner-crash-hooks")]
        super::model_capture::remember_sources(
            lin.session_ref,
            lin.lineage,
            rendered_version(&edits),
            &edits,
            version.is_none().then_some(&setup.initial),
        );
        if let Some(version) = version.filter(|version| {
            engine
                .applied()
                .is_some_and(|(applied, _)| applied == *version)
        }) {
            record.applied_floor = record.applied_floor.max(version);
        }
        Ok(Rendered {
            version: rendered_version(&edits),
            edits,
        })
    }

    pub(crate) fn cache_ttl(
        &self,
        session_ref: &str,
    ) -> Result<Option<super::contract::cache_ttl::CacheTtl>, crate::Error> {
        Ok(self.state(session_ref)?.cache_ttl)
    }

    /// Older sessions may have a Setup cache TTL but no service-side TTL state.
    /// Return `None` to allow fallback to that Setup; after a model switch,
    /// `Some(None)` prevents reuse of the old Setup TTL when the new ride did not answer.
    pub(crate) fn cache_ttl_state(
        &self,
        session_ref: &str,
    ) -> Result<Option<Option<super::contract::cache_ttl::CacheTtl>>, crate::Error> {
        let state = self.state(session_ref)?;
        Ok(state.cache_ttl_initialized.then_some(state.cache_ttl))
    }

    pub(crate) async fn rewrite_ride(
        &self,
        input: StepInput<'_>,
        record: &mut SessionCompaction,
        request: &crate::bridge::shim_v4::RewriteRide,
    ) -> Result<Value, crate::Error> {
        let reference = input.lin.session_ref;
        self.begin_rewrite(reference, record, request)?;
        let fetched = self
            .fetch_rewrite(reference, record, input.project, request)
            .await?;
        let answer = self.finish_rewrite(input.lin, record, fetched)?;
        self.republish(reference).await;
        Ok(answer)
    }

    pub(crate) fn begin_rewrite(
        &self,
        reference: &str,
        record: &SessionCompaction,
        request: &crate::bridge::shim_v4::RewriteRide,
    ) -> Result<(), crate::Error> {
        let setup = record.setup.as_ref().ok_or("compaction_setup_missing")?;
        let mut state = self.state(reference)?;
        if !state.cache_ttl_initialized {
            state.cache_ttl = setup.cache_ttl.clone();
        }
        if state
            .cache_ttl
            .as_ref()
            .is_some_and(|ttl| ttl.model != request.model)
        {
            state.cache_ttl = None;
        }
        state.step_model = Some(request.model.clone());
        state.cache_ttl_initialized = true;
        self.put_state(reference, &state)?;
        if request.cause == RideCause::ModelChange {
            let _ = self
                .engine(reference)?
                .queue_event(super::contract::notice::Event::ModelChange, false);
        }
        Ok(())
    }

    pub(crate) async fn fetch_rewrite(
        &self,
        reference: &str,
        record: &SessionCompaction,
        project: Project<'_>,
        request: &crate::bridge::shim_v4::RewriteRide,
    ) -> Result<FetchedRewrite, crate::Error> {
        let setup = record.setup.as_ref().ok_or("compaction_setup_missing")?;
        let mut machine = Machine::new(reference, setup.ceiling.clone(), request.sent_ttl_ms)?;
        let clock = Monotonic(tokio::time::Instant::now());
        let Ok(Action::Ride(ride)) =
            machine.rewrite_with_budget(&clock, request.cause.clone(), request.deadline_ms)
        else {
            return Ok(FetchedRewrite {
                view: None,
                ttl: None,
            });
        };
        let client = self.routes.client(&record.item.provider, project);
        let engine = self.engine(reference)?;
        let held = engine
            .pending()
            .map(|(version, _)| version)
            .max(engine.applied().map(|(version, _)| version));
        let call = RewriteCall {
            client: &client,
            held,
            ttl: Mutex::new(None),
        };
        let view = machine.ride(&clock, &call, ride).await;
        let ttl = if clock.now_ms() < request.deadline_ms {
            call.ttl
                .into_inner()
                .map_err(|_| "ride ttl poisoned")?
                .filter(|ttl| ttl.model == request.model)
        } else {
            None
        };
        Ok(FetchedRewrite { view, ttl })
    }

    pub(crate) fn finish_rewrite(
        &self,
        lin: Lineage<'_>,
        record: &mut SessionCompaction,
        fetched: FetchedRewrite,
    ) -> Result<Value, crate::Error> {
        let reference = lin.session_ref;
        let engine = self.engine(reference)?;
        if let Some(view) = &fetched.view {
            self.intake_ride(&engine, view, &lin)?;
        }
        let mut answer = json!({"nothing":true});
        if fetched.view.is_some() {
            let rendered = self.window_view(lin, record)?;
            answer = json!({"view":{"view_version":rendered.version,"edits":rendered.edits}});
        }
        if let Some(ttl) = fetched.ttl {
            let mut state = self.state(reference)?;
            state.cache_ttl = Some(ttl);
            self.put_state(reference, &state)?;
        }
        answer["cache_ttl"] = serde_json::to_value(self.cache_ttl(reference)?)?;
        Ok(answer)
    }

    pub fn open(
        store: Arc<SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        routes: Arc<dyn Routes>,
        bus: Arc<dyn publisher::Bus>,
        clock: crate::runner::Clock,
    ) -> Result<Arc<Self>, crate::Error> {
        thalamus_runner_core::retention::enable(&store)?;
        if store.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
            return Err("harness_compaction_schema_ahead".into());
        }
        if store
            .migrate(
                thalamus_runner_core::compaction::store::NAMESPACE,
                thalamus_runner_core::compaction::store::MIGRATIONS,
            )?
            .store_ahead()
        {
            return Err("runner_compaction_schema_ahead".into());
        }
        Ok(Arc::new(Self {
            tags: TagStore::from_shared(store.clone(), high_water.clone())?,
            taggers: Mutex::new(HashMap::new()),
            cut_taggers: Mutex::new(HashMap::new()),
            high_water,
            store,
            engines: Mutex::new(HashMap::new()),
            publishers: Mutex::new(HashMap::new()),
            routes,
            bus,
            holds: Mutex::new(HashMap::new()),
            described: Mutex::new(Default::default()),
            clock,
        }))
    }

    pub fn tags(&self) -> &TagStore {
        &self.tags
    }

    /// The session's numbering, brought up to date with `lin`, or `None` when the
    /// session's plan renders no tags. Only the entries appended since the last call on
    /// the same lineage and anchor are read: entries never change within a lineage.
    /// Before the numbers can reach anyone, the session's exposed bound is raised to the
    /// highest of them, so a later restore of an older store knows how high they went.
    /// `at_step_boundary` is false while the session's step may still be running its
    /// tool calls: a renumbering then waits and the numbers the model saw stay.
    pub fn numbering(
        &self,
        lin: &Lineage<'_>,
        at_step_boundary: bool,
    ) -> Result<Option<Arc<Numbering>>, crate::Error> {
        if !lin.render_tags {
            return Ok(None);
        }
        let basis = Basis::new(
            lin.session_ref,
            lin.lineage,
            self.tags.anchor(lin.session_ref)?,
        );
        let count = lin.count();
        let head = {
            let mut taggers = self.taggers.lock().map_err(|_| "taggers poisoned")?;
            let tags = taggers.entry(lin.session_ref.to_owned()).or_default();
            if tags.basis.as_ref() != Some(&basis) || tags.entries > count {
                tags.basis = Some(basis.clone());
                tags.entries = 0;
                tags.stream = opencode::NumberingStream::default();
            }
            for (ordinal, message) in lin.source.messages(tags.entries)? {
                tags.stream
                    .push(&message, lin.source.tag_rendered(ordinal)?);
            }
            tags.entries = count;
            match tags
                .tagger
                .observe(basis, &tags.stream.parts, at_step_boundary)?
            {
                thalamus_runner_core::computed::Observed::Staged => {}
                _ => tags.covered = count,
            }
            tags.tagger.head()
        };
        if let Some(head) = &head {
            if let Err(error) = self.tags.expose(lin.session_ref, head.highest()) {
                // Numbers the bound does not cover must not be served from memory.
                self.forget_numbering(lin.session_ref)?;
                return Err(error.into());
            }
        }
        Ok(head)
    }

    /// The numbering a read of `lineage` can use without bringing it up to date: the
    /// session's current one, when it numbers that lineage and the exposed bound
    /// covers it.
    pub fn current_numbering(&self, session_ref: &str, lineage: &str) -> Option<Arc<Numbering>> {
        let head = self.taggers.lock().ok()?.get(session_ref)?.tagger.head()?;
        let covered = self
            .tags
            .exposed(session_ref)
            .is_ok_and(|bound| bound >= head.highest());
        (head.basis().lineage == lineage && covered).then_some(head)
    }

    pub(crate) fn cut_numbering_ready(&self, session: &str, lineage: &str) -> bool {
        self.cut_taggers
            .lock()
            .is_ok_and(|taggers| taggers.get(session).is_some_and(|(id, _)| id == lineage))
    }

    pub(crate) fn numbering_checkpoint(&self, lin: &Lineage<'_>) -> Result<u64, crate::Error> {
        if let Some(numbers) = self.numbering(lin, true)? {
            return Ok(numbers.highest());
        }
        let thalamus_runner_core::computed::AnchorSource::Stored { checkpoint, .. } =
            self.tags.anchor(lin.session_ref)?;
        Ok(checkpoint)
    }

    /// The new window starts after the dropped prefix, not after the old highest.
    /// Counting retained parts from the highest would assign them different tags.
    pub(crate) fn cut_numbering_checkpoint(
        &self,
        lin: &Lineage<'_>,
        first: Option<&str>,
    ) -> Result<u64, crate::Error> {
        let Some(head) = self.numbering(lin, true)? else {
            return self.numbering_checkpoint(lin);
        };
        let Some(first) = first else {
            return Ok(head.highest());
        };
        let taggers = self.taggers.lock().map_err(|_| "taggers poisoned")?;
        let tags = taggers
            .get(lin.session_ref)
            .ok_or("cut numbering missing")?;
        let head = tags.tagger.head().ok_or("cut numbering missing")?;
        Ok(head.checkpoint_at(&tags.stream.parts, first)?)
    }

    pub(crate) fn prepare_cut_notice(
        &self,
        lin: Lineage<'_>,
        through: u64,
        digest: &str,
    ) -> Result<CutNotice, crate::Error> {
        let facts = lin.source.facts(lin.count())?;
        let state = self.state(lin.session_ref)?;
        let (_, model) = lin.step_model(&facts)?;
        Ok(CutNotice {
            batch: uuid::Uuid::new_v4().to_string(),
            lineage: lin.lineage.into(),
            through,
            digest: digest.into(),
            first: lin.source.first_ordinal(),
            model,
            estimate: state.request_size(facts.chars.div_ceil(4)),
            window: state.window,
            usage: facts.usage,
        })
    }

    pub(crate) fn record_cut_notice(
        &self,
        session: &str,
        lineage: &str,
        prepared: &CutNotice,
    ) -> Result<u64, crate::Error> {
        let engine = self.engine(session)?;
        let notice = engine
            .record_cut_window_notice(
                &prepared.batch,
                NoticeInput {
                    lineage,
                    descent: None,
                    through_ordinal: prepared.through,
                    message: &Value::Null,
                    est_tokens: prepared.estimate,
                    model: &prepared.model,
                    window: prepared.window,
                    last_usage: prepared
                        .usage
                        .map(|(a, b, c, d)| LastUsage::new(a, b, c, d)),
                },
                prepared.through + 1,
                &prepared.digest,
                Some(NoticeDescent::new(
                    &prepared.lineage,
                    prepared.through,
                    &prepared.digest,
                )),
            )
            .map_err(store_error)?;
        Ok(notice.seq)
    }

    pub(crate) fn prepare_cut_numbering(
        &self,
        lin: Lineage<'_>,
        checkpoint: u64,
    ) -> Result<(), crate::Error> {
        let basis = Basis::new(
            lin.session_ref,
            lin.lineage,
            thalamus_runner_core::computed::AnchorSource::Stored {
                checkpoint,
                cut: None,
            },
        );
        let mut tags = SessionTags {
            basis: Some(basis.clone()),
            entries: lin.count(),
            covered: lin.count(),
            ..Default::default()
        };
        if lin.render_tags {
            for (ordinal, message) in lin.source.messages(0)? {
                tags.stream
                    .push(&message, lin.source.tag_rendered(ordinal)?);
            }
        }
        tags.tagger.observe(basis, &tags.stream.parts, true)?;
        if let Some(head) = tags.tagger.head() {
            self.tags.expose(lin.session_ref, head.highest())?;
        }
        self.cut_taggers
            .lock()
            .map_err(|_| "cut taggers poisoned")?
            .insert(lin.session_ref.into(), (lin.lineage.into(), tags));
        Ok(())
    }

    pub(crate) fn extend_cut_numbering(
        &self,
        lin: Lineage<'_>,
        checkpoint: u64,
    ) -> Result<bool, crate::Error> {
        let mut taggers = self
            .cut_taggers
            .lock()
            .map_err(|_| "cut taggers poisoned")?;
        let Some((id, tags)) = taggers.get_mut(lin.session_ref) else {
            return Ok(false);
        };
        if id != lin.lineage
            || tags
                .basis
                .as_ref()
                .is_none_or(|basis| basis.checkpoint() != checkpoint)
            || tags.entries > lin.count()
        {
            return Ok(false);
        }
        if lin.render_tags {
            for (ordinal, message) in lin.source.messages(tags.entries)? {
                tags.stream
                    .push(&message, lin.source.tag_rendered(ordinal)?);
            }
            tags.tagger.observe(
                tags.basis.clone().expect("checked basis"),
                &tags.stream.parts,
                true,
            )?;
            if let Some(head) = tags.tagger.head() {
                self.tags.expose(lin.session_ref, head.highest())?;
            }
        }
        tags.entries = lin.count();
        tags.covered = lin.count();
        Ok(true)
    }

    pub(crate) fn activate_cut_numbering(
        &self,
        session: &str,
        lineage: &str,
    ) -> Result<(), crate::Error> {
        let (id, tags) = self
            .cut_taggers
            .lock()
            .map_err(|_| "cut taggers poisoned")?
            .remove(session)
            .ok_or("cut numbering missing")?;
        if id != lineage {
            return Err("cut numbering changed".into());
        }
        self.taggers
            .lock()
            .map_err(|_| "taggers poisoned")?
            .insert(session.into(), tags);
        Ok(())
    }

    /// Forget the session's in-memory numbering, after its anchor changed.
    fn forget_numbering(&self, session_ref: &str) -> Result<(), crate::Error> {
        self.cut_taggers
            .lock()
            .map_err(|_| "cut taggers poisoned")?
            .remove(session_ref);
        self.taggers
            .lock()
            .map_err(|_| "taggers poisoned")?
            .remove(session_ref);
        Ok(())
    }

    pub fn engine(&self, session_ref: &str) -> Result<Arc<Engine>, crate::Error> {
        let mut engines = self
            .engines
            .lock()
            .map_err(|_| "compaction engines poisoned")?;
        if let Some(engine) = engines.get(session_ref) {
            return Ok(engine.clone());
        }
        let engine = Arc::new(
            Engine::open(self.store.clone(), self.high_water.clone(), session_ref)
                .map_err(store_error)?,
        );
        engines.insert(session_ref.to_owned(), engine.clone());
        Ok(engine)
    }

    fn state(&self, session_ref: &str) -> Result<State, crate::Error> {
        let text: Option<String> = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT state FROM harness_compaction_state WHERE session_ref=?1",
                [session_ref],
                |row| row.get(0),
            )
            .optional()
        })?;
        Ok(match text {
            Some(text) => serde_json::from_str(&text)?,
            None => State::default(),
        })
    }

    fn put_state(&self, session_ref: &str, state: &State) -> Result<(), crate::Error> {
        let text = serde_json::to_string(state)?;
        self.store.with_conn_fenced(|conn| {
            conn.execute(
                "INSERT INTO harness_compaction_state VALUES (?1,?2) ON CONFLICT(session_ref) DO UPDATE SET state=excluded.state",
                params![session_ref, text],
            )?;
            Ok(())
        })?;
        Ok(())
    }

    /// The model's limits as the host's system hook reported them for the session.
    pub fn limits(&self, session_ref: &str, window: Option<u64>, output: Option<u64>) {
        let Ok(mut state) = self.state(session_ref) else {
            return;
        };
        if (state.window, state.output) != (window, output) && window.is_some() {
            state.window = window;
            state.output = output;
            let _ = self.put_state(session_ref, &state);
        }
    }

    /// The `context_ceiling_wait` status of a held model step, as an absolute deadline.
    pub fn waiting(&self, session_ref: &str) -> Option<Waiting> {
        self.holds.lock().ok()?.get(session_ref).cloned()
    }

    /// Record that a model step was refused (`Some`), or that the refusal has been
    /// reported (`None`).
    pub fn set_step_refusal(&self, session_ref: &str, refusal: Option<StepRefusal>) {
        let Ok(mut state) = self.state(session_ref) else {
            tracing::warn!(target: "compaction", reason = "step_refusal_unrecorded", "compaction state unreadable");
            return;
        };
        if state.refused_step != refusal {
            state.refused_step = refusal;
            if let Err(error) = self.put_state(session_ref, &state) {
                tracing::warn!(target: "compaction", reason = "step_refusal_unrecorded", error = %error, "step refusal not recorded");
            }
        }
    }

    /// The session's compaction progress as tests compare it: everything recorded
    /// except the random id of a notice batch in flight.
    #[cfg(test)]
    pub(crate) fn state_for_test(&self, session_ref: &str) -> Value {
        let mut state = serde_json::to_value(self.state(session_ref).unwrap()).unwrap();
        state.as_object_mut().unwrap().remove("notice_batch");
        state
    }

    pub(crate) fn version_state(&self, session_ref: &str) -> Result<Value, crate::Error> {
        Ok(serde_json::to_value(self.state(session_ref)?)?)
    }

    /// The reason the last model step was refused, while it stands.
    pub fn step_refusal(&self, session_ref: &str) -> Option<StepRefusal> {
        self.state(session_ref).ok()?.refused_step
    }

    /// A ceiling refusal still standing for the session. A newer view clears it.
    pub fn ceiling(&self, session_ref: &str) -> Option<ContextCeilingDetail> {
        self.state(session_ref).ok()?.ceiling
    }

    pub(crate) fn setup_generation(&self, reference: &str) -> Result<u64, crate::Error> {
        Ok(self.store.with_read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT generation FROM runner_retention WHERE session=?1",
                    [reference],
                    |row| row.get(0),
                )
                .optional()?
                .unwrap_or(0))
        })?)
    }

    fn setup_intent(
        &self,
        reference: &str,
        lineage: &str,
    ) -> Result<Option<SetupIntent>, crate::Error> {
        Ok(self.store.with_read(|conn|conn.query_row("SELECT request_id,request,receipt FROM harness_compaction_setup WHERE session_ref=?1 AND lineage=?2",params![reference,lineage],|row|Ok(SetupIntent{request_id:row.get(0)?,request:row.get(1)?,receipt:row.get(2)?})).optional())?)
    }

    fn store_setup_intent(
        &self,
        reference: &str,
        lineage: &str,
        request: &SetupRequest,
        generation: u64,
    ) -> Result<SetupIntent, crate::Error> {
        let bytes = Client::setup_bytes(request)
            .map_err(|error| format!("Setup serialization failed: {error:?}"))?;
        Ok(self.store.with_conn_fenced(|tx| {
            check_setup_generation(tx,reference,generation)?;
            tx.execute("INSERT OR IGNORE INTO harness_compaction_setup(session_ref,lineage,request_id,request) VALUES(?1,?2,?3,?4)",params![reference,lineage,request.request_id,bytes])?;
            tx.query_row("SELECT request_id,request,receipt FROM harness_compaction_setup WHERE session_ref=?1 AND lineage=?2",params![reference,lineage],|row|Ok(SetupIntent{request_id:row.get(0)?,request:row.get(1)?,receipt:row.get(2)?}))
        })?)
    }

    fn store_setup_receipt(
        &self,
        reference: &str,
        lineage: &str,
        request: &[u8],
        receipt: &[u8],
        generation: u64,
    ) -> Result<(), crate::Error> {
        self.store.with_conn_fenced(|tx| {
            check_setup_generation(tx,reference,generation)?;
            let changed=tx.execute("UPDATE harness_compaction_setup SET receipt=?4 WHERE session_ref=?1 AND lineage=?2 AND request=?3",params![reference,lineage,request,receipt])?;
            if changed != 1 { return Err(rusqlite::Error::InvalidParameterName("Setup intent disappeared".into())); }
            Ok(())
        })?;
        Ok(())
    }

    pub async fn setup(
        &self,
        record: &SessionCompaction,
        input: SetupInput<'_>,
    ) -> Result<Setup, SetupFailure> {
        let generation =
            self.setup_generation(input.session_ref)
                .map_err(|error| SetupFailure {
                    code: "compaction_unavailable".into(),
                    reason: error.to_string(),
                    provider_code: None,
                })?;
        let prepared = self.fetch_setup(record, input, None, generation).await?;
        self.apply_setup(prepared)
    }

    /// Fetch a Setup answer without changing this session's tags or cache state.
    /// Before installing the answer, the runner checks that the session identity
    /// captured before the fetch still matches the stored session.
    pub(crate) async fn fetch_setup(
        &self,
        record: &SessionCompaction,
        input: SetupInput<'_>,
        limits: Option<(u64, Option<u64>)>,
        generation: u64,
    ) -> Result<PreparedSetup, SetupFailure> {
        let unavailable = |reason: String| SetupFailure {
            code: cortexkit_role_llm_runner::errors::provider_codes::COMPACTION_UNAVAILABLE.into(),
            reason,
            provider_code: None,
        };
        let client = self.routes.client(&record.item.provider, input.project);
        let lineage = input.lineage.unwrap_or("");
        let stored = self
            .setup_intent(input.session_ref, lineage)
            .map_err(|error| unavailable(error.to_string()))?;
        let described = stored.is_some()
            || self
                .described
                .lock()
                .map(|d| d.contains(&record.item.provider))
                .unwrap_or(false);
        if !described {
            match client.describe(SETUP_BUDGET).await {
                Ok(_) => {
                    if let Ok(mut d) = self.described.lock() {
                        d.insert(record.item.provider.clone());
                    }
                }
                Err(ClientError::Describe(problems)) => {
                    return Err(unavailable(format!(
                        "the compaction provider lacks {}",
                        problems.join(",")
                    )))
                }
                Err(_) => return Err(unavailable("role.describe failed".into())),
            }
        }
        let state = self.state(input.session_ref).map_err(|error| {
            unavailable(format!(
                "the session's compaction state is unreadable: {error}"
            ))
        })?;
        let Some(profile) = super::serializer_profile(input.harness) else {
            return Err(unavailable(format!(
                "this runner serves no entries for harness {:?}",
                input.harness
            )));
        };
        let mut params = record.item.params.clone();
        match params.get(super::SERIALIZER_PROFILE_PARAM) {
            None => {
                params.insert(super::SERIALIZER_PROFILE_PARAM.into(), profile.into());
            }
            Some(named) if named == profile => {}
            Some(_) => {
                return Err(unavailable(format!(
                    "the plan names a serializer profile this session's entries are not in; they are {profile}"
                )))
            }
        }
        let (window, output) = limits
            .map(|(window, output)| (Some(window), output))
            .unwrap_or((state.window, state.output));
        let intent = match stored {
            Some(intent) => intent,
            None => {
                let mut request = SetupRequest::new(
                    input.session,
                    input.harness,
                    uuid::Uuid::new_v4().to_string(),
                    record.item.composition.clone(),
                    input.model,
                    (self.clock)(),
                )
                .with_item(record.item.preset.clone(), params.clone())
                .with_model_details(input.variant.map(str::to_owned), window, output)
                // A moved session's prepared window can be too large for one Setup reply,
                // so the provider may publish it as a view and name it due instead, or
                // promise one it builds after our first notice (`view_pending`).
                .with_view_due_max_ms(VIEW_DUE_MAX_MS)
                .with_view_features(vec![
                    super::contract::setup::VIEW_FEATURE_VIEW_PENDING.into(),
                ]);
                if let Some(lineage) = input.lineage {
                    request = request.with_lineage(lineage);
                }
                if let Some(newest) = input.newest {
                    request = request.with_newest(newest);
                }
                if let Some(descent) = input.descends_from {
                    request = request.with_descends_from(descent.clone());
                }
                self.store_setup_intent(input.session_ref, lineage, &request, generation)
                    .map_err(|error| unavailable(error.to_string()))?
            }
        };
        let envelope: Value = serde_json::from_slice(&intent.request)
            .map_err(|error| unavailable(error.to_string()))?;
        if envelope["method"] != "compaction.setup"
            || envelope["params"]["request_id"] != intent.request_id
            || envelope["params"]["lineage_id"].as_str().unwrap_or("") != lineage
        {
            return Err(unavailable(
                "stored Setup intent identity is invalid".into(),
            ));
        }
        if envelope["params"]["params"] != Value::Object(params)
            || envelope["params"]["composition"] != Value::Object(record.item.composition.clone())
            || envelope["params"]["preset"] != json!(record.item.preset)
        {
            return Err(SetupFailure {
                code: "invalid_params".into(),
                reason: "stored Setup plan is frozen".into(),
                provider_code: None,
            });
        }
        let request: SetupRequest = serde_json::from_value(envelope["params"].clone())
            .map_err(|error| unavailable(error.to_string()))?;
        self.store
            .with_conn_fenced(|tx| check_setup_generation(tx, input.session_ref, generation))
            .map_err(|error| unavailable(error.to_string()))?;
        let bytes = match intent.receipt {
            Some(bytes) => bytes,
            None => {
                tracing::info!(target:"thalamus-harness.compaction",session=input.session_ref,lineage,request_id=%intent.request_id,"sending durable Setup intent");
                let bytes = client
                    .send_raw(&intent.request, SETUP_BUDGET)
                    .await
                    .map_err(|error| match error {
                        // The provider refused this exact request as invalid: settle it
                        // for its lineage instead of resending the same bytes.
                        ClientError::Refused { code, .. } => SetupFailure {
                            code: cortexkit_role_llm_runner::errors::provider_codes::COMPACTION_UNAVAILABLE.into(),
                            reason: SETUP_REFUSED_BY_PROVIDER.into(),
                            provider_code: Some(code),
                        },
                        error => unavailable(format!("compaction.setup failed: {error:?}")),
                    })?;
                let answer = Client::decode_setup(&request, &bytes)
                    .map_err(|error| unavailable(format!("compaction.setup failed: {error:?}")))?;
                if answer.initial().is_some() {
                    #[cfg(feature = "runner-crash-hooks")]
                    crate::runner::crash_hook::reached("SetupAcceptedBeforeReceipt");
                    self.store_setup_receipt(
                        input.session_ref,
                        lineage,
                        &intent.request,
                        &bytes,
                        generation,
                    )
                    .map_err(|error| unavailable(error.to_string()))?;
                }
                bytes
            }
        };
        let answer = Client::decode_setup(&request, &bytes)
            .map_err(|error| unavailable(format!("compaction.setup failed: {error:?}")))?;
        if input.descends_from.is_some() && answer.checkpoint().is_some() {
            return Err(unavailable("checkpoint_on_descent".into()));
        }
        if answer.initial().is_none() {
            if let Some(code) = answer.refuse_code() {
                return Err(SetupFailure {
                    code: code.as_str().to_owned(),
                    reason: answer.refuse_reason().unwrap_or_default().to_owned(),
                    provider_code: answer.provider_code().map(str::to_owned),
                });
            }
            return Err(unavailable(
                "compaction.setup returned an unknown answer".into(),
            ));
        }
        Ok(PreparedSetup {
            answer,
            session_ref: input.session_ref.to_owned(),
            model: request.model.clone(),
            had_setup: record.setup.is_some(),
            ttl_view_version: state.ttl_view_version,
        })
    }

    pub(crate) fn apply_setup(&self, prepared: PreparedSetup) -> Result<Setup, SetupFailure> {
        let unavailable = |reason: String| SetupFailure {
            code: cortexkit_role_llm_runner::errors::provider_codes::COMPACTION_UNAVAILABLE.into(),
            reason,
            provider_code: None,
        };
        let PreparedSetup {
            answer,
            session_ref,
            model,
            had_setup,
            ttl_view_version,
        } = prepared;
        let mut adoption = None;
        if let Some(checkpoint) = answer.checkpoint() {
            // A runner declaring `message_checkpoint` takes the message boundary from the
            // same checkpoint, and never reads a missing counter as 0: an incomplete
            // checkpoint fails Setup by name (llm-runner §9.6).
            cortexkit_role_llm_runner::tags::message_checkpoint_anchors(checkpoint, true, true)
                .map_err(|_| unavailable(MESSAGE_CHECKPOINT_INCOMPLETE.into()))?;
            adoption = checkpoint
                .message_count
                .zip(checkpoint.head_cut.clone())
                .map(|(message_count, head_cut)| Adoption {
                    message_count,
                    head_cut,
                });
            if had_setup {
                self.tags
                    .lineage_checkpoint(&session_ref, checkpoint.tag_checkpoint)
                    .map_err(|error| unavailable(error.to_string()))?;
            } else {
                self.tags
                    .setup_checkpoint(
                        &session_ref,
                        checkpoint.tag_checkpoint,
                        Some(&checkpoint.cut),
                    )
                    .map_err(|error| unavailable(error.to_string()))?;
            }
            self.forget_numbering(&session_ref)
                .map_err(|error| unavailable(error.to_string()))?;
        }
        let mut state = self
            .state(&session_ref)
            .map_err(|error| unavailable(error.to_string()))?;
        if state.ttl_view_version == ttl_view_version
            && state
                .step_model
                .as_ref()
                .is_none_or(|current| *current == model)
        {
            state.cache_ttl = answer.cache_ttl().filter(|ttl| ttl.model == model).cloned();
            state.cache_ttl_initialized = true;
            state.ttl_view_version = None;
        }
        self.put_state(&session_ref, &state)
            .map_err(|error| unavailable(error.to_string()))?;
        Ok(Setup {
            initial: answer.initial().expect("validated Setup answer").clone(),
            cache_ttl: answer.cache_ttl().cloned(),
            ceiling: answer.ceiling().cloned(),
            adoption,
            view_due: answer.view_due().cloned(),
            view_pending: answer.view_pending().cloned(),
        })
    }
}

impl Compaction {
    /// Bring the session's numbering up to date and announce the newest entry, after
    /// the runner made the entries durable. Both are idempotent, so a crash between the
    /// transcript write and either step is finished by the next call. `transition`
    /// names the lineage this one replaced, when the runner moved lineage because the
    /// host's history changed. `at_step_boundary` is false while a model step may still
    /// be running its tool calls: a renumbering then waits for that step's boundary.
    pub(crate) fn ingest_record(
        &self,
        lin: Lineage<'_>,
        record: &mut SessionCompaction,
        transition: Option<&Transition<'_>>,
        at_step_boundary: bool,
    ) -> Result<(), crate::Error> {
        let mut state = self.state(lin.session_ref)?;
        let count = lin.count();
        // A provider overflow is looked for among every entry tagging covers on this
        // lineage, including the shared prefix of a replaced lineage.
        let scan_from = self.start_lineage(&mut state, &lin, transition, true);
        let engine = self.engine(lin.session_ref)?;
        self.numbering(&lin, at_step_boundary)?;
        let facts = lin.source.facts(count)?;
        if let Some((ordinal, overflow)) = facts
            .overflow
            .clone()
            .filter(|(ordinal, _)| *ordinal >= scan_from && *ordinal < count)
        {
            state.overflow = Some(OverflowHold {
                overflow,
                version: engine.applied().map(|(version, _)| version),
                ordinal,
            });
        }
        state.tagged = count;
        record.tag_floor = record.tag_floor.max(self.tags.exposed(lin.session_ref)?);
        self.learn_overhead(&mut state, &engine, &lin, &facts)?;
        let fresh = state.noticed < count || engine.notice_due().map_err(store_error)?;
        if state.notice_batch.is_none() && fresh && count > 0 {
            state.notice_batch = Some(NoticeBatch {
                id: uuid::Uuid::new_v4().to_string(),
                entries: count as usize,
            });
        }
        self.put_state(lin.session_ref, &state)?;
        if let Some(batch) = state.notice_batch.clone() {
            if batch.entries as u64 > count {
                return Err("notice_batch_transcript_changed".into());
            }
            self.notice(
                &engine,
                &lin,
                batch.entries as u64,
                &state,
                transition,
                &batch.id,
            )?;
            record.notice_floor = record.notice_floor.max(engine.seq());
            state.noticed = batch.entries as u64;
            state.notice_batch = None;
            self.put_state(lin.session_ref, &state)?;
        }
        Ok(())
    }

    pub async fn ingest(
        &self,
        lin: Lineage<'_>,
        record: &mut SessionCompaction,
        transition: Option<&Transition<'_>>,
        at_step_boundary: bool,
    ) -> Result<(), crate::Error> {
        let reference = lin.session_ref;
        self.ingest_record(lin, record, transition, at_step_boundary)?;
        self.republish(reference).await;
        Ok(())
    }

    /// Point the ingest cursor at `lin`'s lineage. On a new lineage it restarts after
    /// the entries a replaced lineage shared with it, which were ingested already;
    /// returns the position scanning starts from before that.
    fn start_lineage(
        &self,
        state: &mut State,
        lin: &Lineage<'_>,
        transition: Option<&Transition<'_>>,
        noticing: bool,
    ) -> u64 {
        if state.lineage.as_deref() == Some(lin.lineage) {
            return state.tagged;
        }
        let carried = match transition {
            Some(transition) if state.lineage.as_deref() == Some(transition.from) => {
                transition.kept.min(state.tagged)
            }
            _ => 0,
        };
        state.lineage = Some(lin.lineage.to_owned());
        state.tagged = carried;
        state.noticed = 0;
        if noticing {
            state.notice_batch = None;
        }
        0
    }

    /// The shim edits that render the tags of a session without a compaction
    /// provider whose plan sets `render_tags`: the views engine's own tag rendering
    /// over an empty plan, so the prefixes and the cleaning of model text are exactly
    /// those of a compacted session.
    pub fn render_tags_only(&self, lin: &Lineage<'_>) -> Result<Rendered, crate::Error> {
        let numbering = self.numbering(lin, true)?;
        self.ready(lin)?;
        let engine = self.engine(lin.session_ref)?;
        let facts = lin.source.facts(lin.count())?;
        let (provider, _) = lin.step_model(&facts)?;
        let harness = lin.source.step_harness();
        let plan = engine
            .prepare_initial_from(
                SourceStep {
                    lineage: lin.lineage,
                    source: lin.source,
                    tags: numbering
                        .as_deref()
                        .map_or(TagRender::Off, TagRender::Render),
                    provider: &provider,
                    harness: &harness,
                    signed_policy: SignedPolicy::StripCompletedOrDefer,
                    revert_below: 0,
                },
                Plan::default(),
            )
            .map_err(store_error)?;
        let edits = lin.source.render(&plan, None)??;
        #[cfg(feature = "runner-crash-hooks")]
        super::model_capture::record_step(lin.session_ref, || lin.source.messages(0), &plan, None)?;
        Ok(Rendered {
            version: rendered_version(&edits),
            edits,
        })
    }

    /// The `{part, tag}` rows of one read entry: every part, numbered when it counts
    /// and the session renders tags. `tag_rendered` is whether the run that wrote the
    /// entry rendered tags, which decides whether the model's text in it is cleaned and
    /// so whether a text part left empty counts. A counted part the numbering does not
    /// hold refuses the read as not ready, never shows the part unnumbered.
    pub fn part_tags(
        numbering: Option<&Numbering>,
        tag_rendered: bool,
        message: &Value,
    ) -> Result<Vec<cortexkit_role_llm_runner::tags::PartTag>, crate::Error> {
        let mid = message["info"]["id"].as_str().ok_or("message_id_missing")?;
        let kinds = Self::counted_kinds(tag_rendered, message)?;
        Self::stored_part_tags(numbering, mid, kinds.iter().map(Option::is_some))
    }

    /// Each part's kind in the tag contract's terms when it counts, `None` when it
    /// does not, in part order. A descriptor record stores these at intake, so a read
    /// that does not load the message body decides counting exactly as one that does.
    pub fn counted_kinds(
        tag_rendered: bool,
        message: &Value,
    ) -> Result<Vec<Option<cortexkit_role_llm_runner::tags::PartKind>>, crate::Error> {
        use cortexkit_role_llm_runner::tags;
        let role = message["info"]["role"].as_str().unwrap_or_default();
        let writer = thalamus_runner_core::computed::writer(tag_rendered);
        Ok(message["parts"]
            .as_array()
            .ok_or("message_parts_missing")?
            .iter()
            .map(|part| {
                let kind =
                    thalamus_runner_core::computed::classify(opencode::content(role, part), writer)
                        .kind;
                tags::counts(kind).then_some(kind)
            })
            .collect())
    }

    /// [`Self::part_tags`] from whether each part counts, one item per part in order,
    /// as an entry's descriptor record stores it. The rows are the same for both read
    /// modes because both take the number from the same numbering.
    pub fn stored_part_tags(
        numbering: Option<&Numbering>,
        mid: &str,
        counts: impl Iterator<Item = bool>,
    ) -> Result<Vec<cortexkit_role_llm_runner::tags::PartTag>, crate::Error> {
        use cortexkit_role_llm_runner::tags::{self, PartTag};
        counts
            .enumerate()
            .map(|(index, counts)| {
                let key = index.to_string();
                let Some(numbering) = numbering.filter(|_| counts) else {
                    return Ok(PartTag::untagged(key));
                };
                let number = numbering
                    .number_of(mid, &key)
                    .ok_or("tag_numbering_not_ready")?;
                Ok(PartTag::tagged(
                    key,
                    tags::format_tag(number).ok_or("tag_numbering_not_ready")?,
                ))
            })
            .collect()
    }

    /// Every entry's counted parts must carry a number before anything is exposed: a
    /// numbering that does not cover the lineage's entries (one that waits for a step
    /// boundary, or was never brought up to date) is not ready.
    pub fn ready(&self, lin: &Lineage<'_>) -> Result<(), crate::Error> {
        if !lin.render_tags {
            return Ok(());
        }
        let taggers = self.taggers.lock().map_err(|_| "taggers poisoned")?;
        let ready = taggers.get(lin.session_ref).is_some_and(|tags| {
            tags.covered == lin.count()
                && tags
                    .tagger
                    .head()
                    .is_some_and(|head| head.basis().lineage == lin.lineage)
        });
        if ready {
            Ok(())
        } else {
            Err("tag_numbering_not_ready".into())
        }
    }

    /// The message-text estimate, in tokens, of the first `count` entries as the next
    /// request carries them: under the view the runner renders now when one applies to
    /// this lineage, else every message as stored. A view replaces only ranges it
    /// covers, never the entries after them, so the view's estimate of the whole
    /// lineage less the stored text of the entries from `count` on is the estimate of
    /// the first `count`.
    fn text_tokens(
        &self,
        engine: &Engine,
        lin: &Lineage<'_>,
        count: u64,
    ) -> Result<u64, crate::Error> {
        let prefix = lin.source.facts(count)?.chars;
        let Some(view) = engine
            .applied_view()
            .filter(|view| view.lineage_id == lin.lineage)
        else {
            return Ok(prefix.div_ceil(4));
        };
        let total = lin.source.facts(lin.count())?.chars;
        let plan = thalamus_runner_core::compaction::plan::preferred_plan(&view);
        Ok(lin
            .source
            .estimate(&plan)?
            .saturating_sub(total.saturating_sub(prefix) / 4))
    }

    /// Learn the request overhead from the newest measured response: the whole request
    /// the provider measured (input plus cache reads and writes) minus the message-text
    /// estimate of that same request, the entries before the response. It needs no
    /// call and no wait, so every ingest does it, on ordinary steps as well as held
    /// ones. Each new reading re-learns it, so the overhead stays put while the system
    /// text and tools stay the same and follows them at the first response after they
    /// change. A step this runner held recorded the exact estimate it rendered
    /// ([`State::sent`]); the response to that step uses it. A response without a real
    /// reading changes nothing: the overhead learned before stands.
    fn learn_overhead(
        &self,
        state: &mut State,
        engine: &Engine,
        lin: &Lineage<'_>,
        facts: &LineageFacts,
    ) -> Result<(), crate::Error> {
        let Some((ordinal, measured)) = facts.reading else {
            return Ok(());
        };
        let before = ordinal.saturating_sub(lin.source.first_ordinal());
        if let Some(sent) = state.sent {
            // The first reading after the held request is that request's own.
            let earlier = lin.source.facts(before)?.reading;
            if ordinal >= sent.entries && earlier.is_none_or(|(at, _)| at < sent.entries) {
                state.overhead = Some(measured.saturating_sub(sent.text_tokens));
                return Ok(());
            }
        }
        let text = self.text_tokens(engine, lin, before)?;
        state.overhead = Some(measured.saturating_sub(text));
        Ok(())
    }

    /// Record a notice for the newest of the first `count` entries. The digest is over
    /// the entry's `message` exactly as `session.read` serves it. A lineage that
    /// replaced another names the shared prefix: the shared entries are identical in
    /// both lineages, so the last one's digest is read from this lineage.
    fn notice(
        &self,
        engine: &Engine,
        lin: &Lineage<'_>,
        count: u64,
        state: &State,
        transition: Option<&Transition<'_>>,
        batch: &str,
    ) -> Result<(), crate::Error> {
        let Some(through) = count
            .checked_sub(1)
            .map(|index| lin.source.ordinal_at_index(index))
            .transpose()?
            .flatten()
        else {
            return Ok(());
        };
        // Digests cover each entry exactly as session.read serves it: cleaned where its
        // writing run rendered tags.
        let exposed = |ordinal: u64| -> Result<Value, crate::Error> {
            let message = lin.source.message(ordinal)?.ok_or("notice_entry_missing")?;
            Ok(opencode::exposed(&message, lin.source.tag_rendered(ordinal)?).unwrap_or(message))
        };
        let message = exposed(through)?;
        let facts = lin.source.facts(count)?;
        let (_, model) = lin.step_model(&facts)?;
        let usage = facts
            .usage
            .map(|(input, read, write, output)| LastUsage::new(input, read, write, output));
        // The whole next request: its message text under the current view plus what
        // the provider measured beyond message text.
        let est = state.request_size(self.text_tokens(engine, lin, count)?);
        let input = NoticeInput {
            lineage: lin.lineage,
            descent: None,
            through_ordinal: through,
            message: &message,
            est_tokens: est,
            model: &model,
            window: state.window,
            last_usage: usage,
        };
        match transition {
            Some(transition) => {
                if let Some(descent) = &transition.descent {
                    return engine
                        .record_window_notice(
                            batch,
                            input,
                            Some(descent.clone()),
                            lin.source.first_ordinal(),
                        )
                        .map(|_| ())
                        .map_err(store_error);
                }
                let shared = transition.kept.min(count);
                let descends_from = match shared
                    .checked_sub(1)
                    .map(|index| lin.source.ordinal_at_index(index))
                    .transpose()?
                    .flatten()
                {
                    Some(last) => {
                        let message = exposed(last)?;
                        Some(NoticeDescent::new(
                            transition.from,
                            last,
                            message_digest(&message),
                        ))
                    }
                    None => None,
                };
                engine.record_window_notice(batch, input, descends_from, lin.source.first_ordinal())
            }
            None => engine.record_window_notice(batch, input, None, lin.source.first_ordinal()),
        }
        .map_err(store_error)?;
        Ok(())
    }

    /// Publish every recorded notice in order. A bus outage leaves them recorded; the
    /// next write or step publishes them with the same sequence numbers.
    async fn publish(&self, session_ref: &str, engine: &Engine) {
        let gate = self
            .publishers
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(session_ref.to_owned())
            .or_default()
            .clone();
        let _publish = gate.lock().await;
        if let Err(error) = publisher::replay(engine, self.bus.as_ref()).await {
            tracing::warn!(target: "compaction", reason = "notice_publish_failed", error = %error, "advance notice stays recorded for the next publish");
        }
    }

    /// Republish any recorded notice of every session, after a restart or reconnect.
    pub async fn republish(&self, session_ref: &str) {
        if let Ok(engine) = self.engine(session_ref) {
            self.publish(session_ref, &engine).await;
        }
    }

    /// Whether the session's tag, notice or view records are behind what its own record
    /// says it exposed: they were lost or scrubbed, and the session must continue on a
    /// new lineage.
    pub fn state_lost(
        &self,
        session_ref: &str,
        record: &SessionCompaction,
    ) -> Result<bool, crate::Error> {
        let engine = self.engine(session_ref)?;
        Ok(self.tags.exposed(session_ref)? < record.tag_floor
            || engine.seq() < record.notice_floor
            || engine.high_water() < record.applied_floor)
    }

    /// Drop every remaining tag, view and notice record of a session whose records were
    /// lost, and continue strictly above the proven floors: numbering restarts from a
    /// checkpoint at `floors.tag`, so every number it shows is above any number exposed
    /// before, and the next notice is above `floors.notice_seq`. The session then
    /// renders Setup's initial message until a newer view applies.
    pub fn continue_after_loss(
        &self,
        session_ref: &str,
        floors: &LostFloors,
        record: &mut SessionCompaction,
    ) -> Result<(), crate::Error> {
        self.erase(session_ref)?;
        let tag = floors.tag.max(record.tag_floor);
        self.tags.restart(session_ref, tag)?;
        record.tag_floor = self.tags.exposed(session_ref)?;
        let seq = floors.notice_seq.max(record.notice_floor);
        self.engine(session_ref)?
            .raise_seq(seq)
            .map_err(store_error)?;
        record.notice_floor = seq;
        record.applied_floor = 0;
        Ok(())
    }

    /// A restore of an older store lost the session's records: number it again from a
    /// checkpoint at `bound`, which bounds every number it may have exposed, on the new
    /// lineage the caller moves it to.
    pub fn restart_numbering(&self, session_ref: &str, bound: u64) -> Result<u64, crate::Error> {
        self.forget_numbering(session_ref)?;
        self.tags.restart(session_ref, bound)?;
        Ok(self.tags.exposed(session_ref)?)
    }

    /// Erase the session's tags, views, notices and compaction state.
    pub fn erase(&self, session_ref: &str) -> Result<(), crate::Error> {
        self.holds
            .lock()
            .map_err(|_| "compaction holds poisoned")?
            .remove(session_ref);
        let engine = self
            .engines
            .lock()
            .map_err(|_| "compaction engines poisoned")?
            .remove(session_ref);
        if let Some(engine) = engine {
            // Drop the old lifetime's cache before opening a cleanup-only engine.
            drop(Arc::try_unwrap(engine).map_err(|_| "compaction engine busy")?);
        }
        let engine = Engine::open(self.store.clone(), self.high_water.clone(), session_ref)
            .map_err(store_error)?;
        engine.erase().map_err(store_error)?;
        self.tags.erase_session(session_ref)?;
        self.forget_numbering(session_ref)?;
        self.store.with_conn_fenced(|conn| {
            conn.execute(
                "DELETE FROM harness_compaction_state WHERE session_ref=?1",
                [session_ref],
            )?;
            conn.execute(
                "DELETE FROM harness_compaction_setup WHERE session_ref=?1",
                [session_ref],
            )?;
            Ok(())
        })?;
        Ok(())
    }
}

/// The inputs of one model step.
pub struct StepInput<'a> {
    pub lin: Lineage<'a>,
    pub project: Project<'a>,
}

impl Compaction {
    /// Render the plan at a step boundary: apply the newest acceptable view, ride on a
    /// model change, hold at the ceiling, and turn the plan into the shim's edits. The
    /// hold never outlasts the ceiling policy's `wait_ms`.
    pub async fn step(&self, input: StepInput<'_>, record: &mut SessionCompaction) -> StepOutcome {
        match self.step_inner(input, record).await {
            Ok(outcome) => outcome,
            Err(error) => {
                tracing::warn!(target: "compaction", reason = "step_failed", error = %error, "model step refused");
                #[cfg(test)]
                eprintln!("compaction step failed: {error}");
                StepOutcome::Unavailable("compaction_step_failed")
            }
        }
    }

    async fn step_inner(
        &self,
        input: StepInput<'_>,
        record: &mut SessionCompaction,
    ) -> Result<StepOutcome, crate::Error> {
        let StepInput { lin, project } = input;
        let Some(setup) = record.setup.clone() else {
            return Ok(StepOutcome::Unavailable("compaction_setup_missing"));
        };
        let engine = self.engine(lin.session_ref)?;
        let facts = lin.source.facts(lin.count())?;
        let (provider, model) = lin.step_model(&facts)?;
        let client = self.routes.client(&record.item.provider, project);
        let mut state = self.state(lin.session_ref)?;
        self.learn_overhead(&mut state, &engine, &lin, &facts)?;
        if let Some(due) = &setup.first_view() {
            if !self.apply_due_view(&engine, &lin, &client, due).await? {
                return Ok(StepOutcome::Unavailable(VIEW_DUE_UNAPPLIED));
            }
        }
        // Legacy callers know only the model cause. Window callers select all
        // rebuild causes in the shim and enter the same executor directly.
        if state.step_model.as_deref().is_some_and(|m| m != model) {
            self.rewrite_ride(
                StepInput { lin, project },
                record,
                &crate::bridge::shim_v4::RewriteRide {
                    cause: RideCause::ModelChange,
                    model: model.clone(),
                    surface_digest: None,
                    sent_ttl_ms: None,
                    deadline_ms: 10_000,
                },
            )
            .await?;
            state = self.state(lin.session_ref)?;
        }
        let (mut plan, mut version) = self.boundary(&engine, &lin, &setup, &provider, false)?;
        let window = state
            .window
            .or_else(|| state.overflow.as_ref().and_then(|o| o.overflow.limit));
        if let Some(window) = window {
            let overflowed = state
                .overflow
                .as_ref()
                .is_some_and(|o| o.version == version || version.is_none());
            let clock = Monotonic(tokio::time::Instant::now());
            let mut machine = Machine::new(lin.session_ref, setup.ceiling.clone(), None)?;
            let size = state.request_size(lin.source.estimate(&plan)?);
            let mut action = machine.begin(&clock, size, window, overflowed, version);
            if let Action::Ride(mut request) = action.clone() {
                if overflowed {
                    let limit = state.overflow.as_ref().and_then(|o| o.overflow.limit);
                    let mut overflow = RideOverflow::new();
                    if let Some(limit) = limit {
                        overflow = overflow.with_reported_limit_tokens(limit);
                    }
                    request = request.with_overflow(overflow);
                }
                self.hold(lin.session_ref, &machine, &clock);
                if let Some(view) = machine
                    .ride(
                        &clock,
                        &Ride {
                            client: &client,
                            held: version,
                        },
                        request,
                    )
                    .await
                {
                    self.intake_ride(&engine, &view, &lin)?;
                }
                loop {
                    (plan, version) = self.boundary(&engine, &lin, &setup, &provider, false)?;
                    let size = state.request_size(lin.source.estimate(&plan)?);
                    action = machine.poll(&clock, size, window, version);
                    match &action {
                        Action::Waiting(_) => {
                            self.hold(lin.session_ref, &machine, &clock);
                            tokio::time::sleep(HOLD_POLL).await;
                        }
                        _ => break,
                    }
                }
                if let Ok(mut holds) = self.holds.lock() {
                    holds.remove(lin.session_ref);
                }
            }
            if let Action::ContextCeiling {
                window,
                size,
                cause,
            } = action
            {
                let detail = ContextCeilingDetail::new(window, size, cause);
                state.ceiling = Some(detail.clone());
                state.step_model = Some(model);
                self.put_state(lin.session_ref, &state)?;
                return Ok(StepOutcome::Ceiling(detail));
            }
        }
        // The request goes out: an overflow pause and a standing refusal are over.
        state.overflow = None;
        state.ceiling = None;
        state.refused_step = None;
        state.step_model = Some(model);
        state.sent = Some(Sent {
            text_tokens: lin.source.estimate(&plan)?,
            entries: lin.count(),
        });
        if let Some(version) = version {
            record.applied_floor = record.applied_floor.max(version);
        }
        let marker = render_marker(&engine, state.marker.as_ref(), false);
        let edits = lin.source.render(&plan, marker.as_ref())??;
        // Test builds record the model input this step renders, for the conformance
        // kit; a step under a view has no nameable replacement source and is skipped.
        #[cfg(feature = "runner-crash-hooks")]
        if version.is_none() {
            super::model_capture::record_step(
                lin.session_ref,
                || lin.source.messages(0),
                &plan,
                Some(&setup.initial),
            )?;
        }
        self.put_state(lin.session_ref, &state)?;
        self.publish(lin.session_ref, &engine).await;
        Ok(StepOutcome::Send(Rendered {
            version: rendered_version(&edits),
            edits,
        }))
    }

    fn hold(&self, session_ref: &str, machine: &Machine, clock: &Monotonic) {
        if let (Some(waiting), Ok(mut holds)) = (machine.waiting(), self.holds.lock()) {
            let left = waiting.deadline_ms.saturating_sub(clock.now_ms());
            holds.insert(
                session_ref.to_owned(),
                Waiting {
                    reason: waiting.reason,
                    deadline_ms: (self.clock)().saturating_add(left),
                },
            );
        }
    }

    /// The step's plan and the applied view's version, or the initial message's plan.
    #[allow(clippy::too_many_arguments)]
    fn boundary(
        &self,
        engine: &Engine,
        lin: &Lineage<'_>,
        setup: &Setup,
        provider: &str,
        preparing: bool,
    ) -> Result<(Plan, Option<u64>), crate::Error> {
        let numbering = self.numbering(lin, true)?;
        self.ready(lin)?;
        let harness = lin.source.step_harness();
        let step = || SourceStep {
            lineage: lin.lineage,
            source: lin.source,
            tags: numbering
                .as_deref()
                .map_or(TagRender::Off, TagRender::Render),
            provider,
            harness: &harness,
            signed_policy: SignedPolicy::StripCompletedOrDefer,
            revert_below: 0,
        };
        let boundary = if preparing {
            engine.prepare_cuts_from(step())
        } else {
            if engine.pending().is_some_and(|(_, cut)| cut.is_some()) {
                engine.prepare_cuts_from(step()).map_err(store_error)?;
            }
            engine.step_holding_cuts_from(step())
        }
        .map_err(store_error)?;
        Ok(match boundary {
            Boundary::View { version, plan, .. } => (plan, Some(version)),
            Boundary::Initial => (
                engine
                    .prepare_initial_from(
                        step(),
                        initial_plan(&setup.initial, lin.source.first_ordinal()),
                    )
                    .map_err(store_error)?,
                None,
            ),
        })
    }

    /// Whether the view a Setup named as due or pending is applied, fetching and applying
    /// it first when it is not. A view that does not arrive, carries another version or
    /// digest, or is not taken as `apply` leaves it due for the next step to try again.
    async fn apply_due_view(
        &self,
        engine: &Engine,
        lin: &Lineage<'_>,
        client: &Client,
        due: &FirstView,
    ) -> Result<bool, crate::Error> {
        if due_applied(engine, due) {
            return Ok(true);
        }
        match fetch_due_view(lin.session_ref, client, due).await {
            Some(view) => self.intake_due_view(lin, &view, due),
            None => Ok(false),
        }
    }

    /// The view a Setup named as due and not yet applied, with the client that fetches
    /// it. Fetching touches no session state, so the window open runs it without the
    /// session's lock: the provider may read the session while it builds the view.
    pub(crate) fn pending_due_view(
        &self,
        session_ref: &str,
        record: &SessionCompaction,
        project: Project<'_>,
    ) -> Result<Option<(FirstView, Client)>, crate::Error> {
        let Some(due) = record.setup.as_ref().and_then(Setup::first_view) else {
            return Ok(None);
        };
        if due_applied(self.engine(session_ref)?.as_ref(), &due) {
            return Ok(None);
        }
        Ok(Some((
            due,
            self.routes.client(&record.item.provider, project),
        )))
    }

    /// Apply a fetched due or pending view, if it is the one Setup named and the engine
    /// takes it as `apply`. Answers whether it applied.
    pub(crate) fn intake_due_view(
        &self,
        lin: &Lineage<'_>,
        view: &CompactionView,
        due: &FirstView,
    ) -> Result<bool, crate::Error> {
        let engine = self.engine(lin.session_ref)?;
        if due_applied(&engine, due) {
            return Ok(true);
        }
        // A promised view announced no digest to compare. The engine's intake still
        // checks the view's own digest and refuses a view of another session, the checks
        // `view::dispose_pending` makes.
        if view.view_version != due.version
            || due
                .digest
                .as_ref()
                .is_some_and(|digest| view.digest != *digest)
        {
            tracing::warn!(target: "compaction", session = lin.session_ref, version = due.version,
                "the fetched view is not the one Setup named as due");
            return Ok(false);
        }
        let outcome = engine
            .intake_window_from(
                &ViewReady::for_view(view),
                view,
                lin.lineage,
                lin.source,
                0,
                lin.source.first_ordinal(),
            )
            .map_err(store_error)?;
        if outcome != ViewDisposition::Apply {
            tracing::warn!(target: "compaction", session = lin.session_ref, version = due.version,
                disposition = ?outcome, "the view Setup named as due was not applied");
            return Ok(false);
        }
        if view.cut.is_none() {
            self.remember_view_ttl(lin.session_ref, view)?;
        }
        Ok(true)
    }

    /// A ride's view is a candidate like a fetched one: checked in the contract's
    /// order and stored before the boundary applies it.
    fn intake_ride(
        &self,
        engine: &Engine,
        view: &CompactionView,
        lin: &Lineage<'_>,
    ) -> Result<(), crate::Error> {
        let outcome = engine
            .intake_window_from(
                &ViewReady::for_view(view),
                view,
                lin.lineage,
                lin.source,
                0,
                lin.source.first_ordinal(),
            )
            .map_err(store_error)?;
        if outcome == ViewDisposition::Apply && view.cut.is_none() {
            self.remember_view_ttl(lin.session_ref, view)?;
        }
        Ok(())
    }

    fn remember_view_ttl(
        &self,
        session_ref: &str,
        view: &CompactionView,
    ) -> Result<(), crate::Error> {
        let mut state = self.state(session_ref)?;
        if state.ttl_view_version.is_none_or(|v| v < view.view_version) {
            if let Some(ttl) = &view.cache_ttl {
                state.observe_view_ttl(ttl);
            }
            state.ttl_view_version = Some(view.view_version);
            self.put_state(session_ref, &state)?;
        }
        Ok(())
    }

    /// Fetch outside the runner's mutation guard. Installation uses a fresh source
    /// under that guard, so intake cannot race a native-cut transaction/cache swap.
    pub(crate) async fn fetch_ready(
        &self,
        delivery: &dyn super::consumer::Delivery,
        provider: &str,
        project: Project<'_>,
    ) -> Result<Option<CompactionView>, crate::Error> {
        let client = self.routes.client(provider, project);
        match client
            .view(
                &ViewGetRequest::for_ready(delivery.ready()),
                Duration::from_secs(5),
            )
            .await
        {
            Ok(ViewGetAnswer::View { view, .. }) => Ok(Some(view)),
            Err(ClientError::Unavailable) => Err("view_get_unavailable".into()),
            _ => Ok(None),
        }
    }

    pub(crate) fn install_ready(
        &self,
        ready: &ViewReady,
        view: &CompactionView,
        lin: Lineage<'_>,
    ) -> Result<(), crate::Error> {
        let engine = self.engine(lin.session_ref)?;
        let outcome = engine
            .intake_window_from(
                ready,
                view,
                lin.lineage,
                lin.source,
                0,
                lin.source.first_ordinal(),
            )
            .map_err(store_error)?;
        if outcome == ViewDisposition::Apply && view.cut.is_none() {
            self.remember_view_ttl(lin.session_ref, view)?;
        }
        let mut state = self.state(lin.session_ref)?;
        if state.ceiling.take().is_some() {
            self.put_state(lin.session_ref, &state)?;
        }
        Ok(())
    }

    /// A renderable cut awaiting the native handshake: `(version, cut_id, through)`.
    /// Preparation is not application; the handshake commits the new lineage and
    /// the view acknowledgement together after the native marker is verified.
    pub fn marker_due(
        &self,
        session_ref: &str,
    ) -> Result<Option<(u64, String, u64)>, crate::Error> {
        let engine = self.engine(session_ref)?;
        let Some((version, cut)) = engine.staged_cut().or_else(|| {
            engine
                .applied()
                .and_then(|(version, cut)| cut.map(|cut| (version, cut)))
        }) else {
            return Ok(None);
        };
        let state = self.state(session_ref)?;
        if state
            .marker
            .as_ref()
            .is_some_and(|m| m.cut_id == cut.cut_id && m.version == version)
        {
            return Ok(None);
        }
        Ok(Some((version, cut.cut_id, cut.through_ordinal)))
    }

    /// Record the host's marker for an applied cut. The next notice reports it.
    pub fn marker_written(
        &self,
        session_ref: &str,
        version: u64,
        cut_id: &str,
        written: Option<WrittenMarker>,
    ) -> Result<(), crate::Error> {
        let mut state = self.state(session_ref)?;
        if let Some(written) = &written {
            if let Some(prior) = state
                .marker
                .as_ref()
                .filter(|prior| prior.version == version && prior.cut_id == cut_id)
            {
                if prior.written.compaction_mid == written.compaction_mid
                    && prior.written.summary_mid == written.summary_mid
                    && prior.written.through_ordinal == written.through_ordinal
                {
                    return Ok(());
                }
                return Err("marker_identity_changed".into());
            }
        }
        let engine = self.engine(session_ref)?;
        let outcome = if written.is_some() {
            super::contract::notice::MarkerOutcome::Applied
        } else {
            super::contract::notice::MarkerOutcome::Unknown
        };
        engine
            .marker_outcome(version, cut_id, outcome)
            .map_err(store_error)?;
        if let Some(written) = written {
            state.marker = Some(MarkerRecord {
                cut_id: cut_id.to_owned(),
                version,
                written,
            });
        }
        // The marker's outcome is reported on the next advance notice. Marking the newest
        // entry as not yet announced makes the next ingest record that notice now,
        // instead of waiting for the transcript to grow.
        state.noticed = state.noticed.saturating_sub(1);
        self.put_state(session_ref, &state)
    }

    pub(crate) fn native_cut_commit(
        &self,
        session: &str,
        version: u64,
        cut_id: &str,
        written: WrittenMarker,
        lineage: &str,
        empty_notice: Option<&CutNotice>,
    ) -> Result<NativeCutCommit, crate::Error> {
        let engine = self.engine(session)?;
        let view = engine.cut_commit(version, cut_id).map_err(store_error)?;
        let mut state = self.state(session)?;
        state.marker = Some(MarkerRecord {
            cut_id: cut_id.into(),
            version,
            written,
        });
        state.noticed = state.noticed.saturating_sub(1);
        state.pending_cut_notice = empty_notice.map(|notice| PendingCutNotice {
            lineage: lineage.into(),
            notice: notice.clone(),
        });
        Ok(NativeCutCommit {
            engine,
            view,
            session: session.into(),
            state: serde_json::to_string(&state)?,
        })
    }

    pub(crate) fn finish_cut_notice(&self, session: &str) -> Result<(), crate::Error> {
        let mut state = self.state(session)?;
        if let Some(pending) = &state.pending_cut_notice {
            self.record_cut_notice(session, &pending.lineage, &pending.notice)?;
            state.pending_cut_notice = None;
            self.put_state(session, &state)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod rewrite_tests {
    use super::*;
    use crate::bridge::shim_v4::RewriteRide;
    use crate::compaction::{client::Transport, contract::cache_ttl::CacheTtl, source::FullSlice};
    use serde_json::json;
    use std::sync::atomic::{AtomicBool, Ordering};

    const SESSION: &str = "357f07b24fd03982c83220c3c73f52fd";
    #[derive(Default)]
    struct Script {
        calls: Mutex<Vec<Value>>,
        projects: Mutex<Vec<(String, Option<String>)>>,
        answer: Mutex<Value>,
        slow: AtomicBool,
    }
    #[async_trait::async_trait]
    impl Transport for Script {
        async fn request(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, ClientError> {
            self.calls
                .lock()
                .unwrap()
                .push(serde_json::from_slice(&body).unwrap());
            if self.slow.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
            Ok(self.answer.lock().unwrap().to_string().into_bytes())
        }
    }
    struct TestRoutes(Arc<Script>);
    impl Routes for TestRoutes {
        fn client(&self, _: &str, project: Project<'_>) -> Client {
            self.0
                .projects
                .lock()
                .unwrap()
                .push((project.root.to_owned(), project.id.map(str::to_owned)));
            Client::new(self.0.clone())
        }
    }
    #[async_trait::async_trait]
    impl publisher::Bus for Script {
        async fn publish_advance(
            &self,
            _: &super::super::contract::notice::AdvanceNotice,
        ) -> Result<(), &'static str> {
            Ok(())
        }
    }
    fn fixture() -> (
        tempfile::TempDir,
        Arc<Compaction>,
        Arc<Script>,
        SessionCompaction,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let (store, _) = crate::tests::open(&dir.path().join("store.db"));
        let script = Arc::new(Script::default());
        *script.answer.lock().unwrap() = json!({"answer":"nothing"});
        let compaction = Compaction::open(
            store.clone(),
            crate::high_water::test_handle(&store),
            Arc::new(TestRoutes(script.clone())),
            script.clone(),
            Arc::new(|| 0),
        )
        .unwrap();
        let record = serde_json::from_value(json!({"item":{"provider":"mc"},"setup":{
            "initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},"replacement":[]}
        }})).unwrap();
        (dir, compaction, script, record)
    }
    fn input(source: &FullSlice) -> StepInput<'_> {
        StepInput {
            lin: Lineage {
                session_ref: SESSION,
                lineage: "l1",
                source,
                render_tags: false,
                model: Some(("p", "a")),
            },
            project: Project {
                root: "/root",
                id: None,
                scope: None,
            },
        }
    }
    fn request(cause: RideCause, model: &str) -> RewriteRide {
        RewriteRide {
            cause,
            model: model.into(),
            surface_digest: None,
            sent_ttl_ms: Some(100),
            deadline_ms: 10_000,
        }
    }

    #[tokio::test]
    async fn all_rewrite_causes_reach_the_provider_and_keep_nothing_ttl() {
        let (_dir, compaction, script, mut record) = fixture();
        let source = FullSlice::new(vec![]);
        for cause in [
            RideCause::ModelChange,
            RideCause::SurfaceChange,
            RideCause::TtlExpired,
        ] {
            *script.answer.lock().unwrap() =
                json!({"answer":"nothing","cache_ttl":{"model":"p/a","ms":42,"configured":true}});
            let reply = compaction
                .rewrite_ride(input(&source), &mut record, &request(cause.clone(), "p/a"))
                .await
                .unwrap();
            assert_eq!(
                reply,
                json!({"nothing":true,"cache_ttl":{"model":"p/a","ms":42,"configured":true}})
            );
            let calls = script.calls.lock().unwrap();
            let last = calls.last().unwrap();
            assert_eq!(last["method"], "compaction.ride");
            assert_eq!(last["params"]["cause"], cause.as_str());
            assert!(last["params"]["deadline_ms"].as_u64().unwrap() <= 10_000);
        }
        assert_eq!(script.calls.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn shim_rewrite_rides_keep_project_folder_and_attribution() {
        let (_dir, compaction, script, mut record) = fixture();
        let source = FullSlice::new(vec![]);
        for id in [None, Some("project-id")] {
            let mut input = input(&source);
            input.project = Project {
                root: "/session-folder",
                id,
                scope: None,
            };
            compaction
                .rewrite_ride(
                    input,
                    &mut record,
                    &request(RideCause::SurfaceChange, "p/a"),
                )
                .await
                .unwrap();
        }
        assert_eq!(
            *script.projects.lock().unwrap(),
            vec![
                ("/session-folder".into(), None),
                ("/session-folder".into(), Some("project-id".into())),
            ]
        );
    }

    #[tokio::test]
    async fn an_inherited_setup_lifetime_survives_a_nothing_surface_ride() {
        let (_dir, compaction, _script, mut record) = fixture();
        let source = FullSlice::new(vec![]);
        let ttl = CacheTtl::new("p/a", None, true);
        record.setup.as_mut().unwrap().cache_ttl = Some(ttl.clone());
        assert_eq!(compaction.cache_ttl_state(SESSION).unwrap(), None);
        let reply = compaction
            .rewrite_ride(
                input(&source),
                &mut record,
                &request(RideCause::SurfaceChange, "p/a"),
            )
            .await
            .unwrap();
        assert_eq!(reply["cache_ttl"], serde_json::to_value(&ttl).unwrap());
        assert_eq!(
            compaction.cache_ttl_state(SESSION).unwrap(),
            Some(Some(ttl))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn timed_out_model_ride_clears_previous_lifetime_and_drops_late_ttl() {
        let (_dir, compaction, script, mut record) = fixture();
        let source = FullSlice::new(vec![]);
        let state = State {
            cache_ttl: Some(CacheTtl::new("p/a", Some(1), true)),
            ..State::default()
        };
        compaction.put_state(SESSION, &state).unwrap();
        assert_eq!(compaction.cache_ttl_state(SESSION).unwrap(), None);
        *script.answer.lock().unwrap() =
            json!({"answer":"nothing","cache_ttl":{"model":"p/b","ms":2,"configured":true}});
        script.slow.store(true, Ordering::SeqCst);
        let start = tokio::time::Instant::now();
        let reply = compaction
            .rewrite_ride(
                input(&source),
                &mut record,
                &request(RideCause::ModelChange, "p/b"),
            )
            .await
            .unwrap();
        assert_eq!(start.elapsed(), Duration::from_secs(10));
        assert_eq!(reply, json!({"nothing":true,"cache_ttl":null}));
        assert_eq!(compaction.cache_ttl(SESSION).unwrap(), None);
        assert_eq!(compaction.cache_ttl_state(SESSION).unwrap(), Some(None));
    }

    #[tokio::test]
    async fn a_view_lifetime_is_kept_before_render_and_a_stale_view_cannot_replace_it() {
        use super::super::contract::view::ViewRange;
        let (_dir, compaction, _script, mut record) = fixture();
        let source = FullSlice::new(vec![(
            0,
            json!({"info":{"id":"m0","role":"user"},"parts":[{"id":"p0","type":"text","text":"hello"}]}),
        )]);
        let lin = input(&source).lin;
        let engine = compaction.engine(SESSION).unwrap();
        for version in [2, 1] {
            let view = CompactionView::new(
                SESSION,
                version,
                "l1",
                MessageRef {
                    ordinal: 0,
                    mid: "m0".into(),
                },
                vec![ViewRange::keep(0, 1)],
            )
            .with_cache_ttl(CacheTtl::new("p/a", Some(version * 100), true));
            compaction.intake_ride(&engine, &view, &lin).unwrap();
        }
        assert_eq!(
            compaction.cache_ttl(SESSION).unwrap(),
            Some(CacheTtl::new("p/a", Some(200), true))
        );
        compaction.window_view(lin, &mut record).unwrap();
        assert_eq!(
            compaction.cache_ttl(SESSION).unwrap(),
            Some(CacheTtl::new("p/a", Some(200), true))
        );
    }

    #[tokio::test]
    async fn view_lifetime_for_a_previous_model_cannot_replace_current_configuration() {
        use super::super::contract::view::ViewRange;
        let (_dir, compaction, _script, _record) = fixture();
        let source = FullSlice::new(vec![(
            0,
            json!({"info":{"id":"m0","role":"user"},"parts":[{"id":"p0","type":"text","text":"hello"}]}),
        )]);
        let lin = input(&source).lin;
        let engine = compaction.engine(SESSION).unwrap();
        let current = CacheTtl::new("p/b", None, true);
        compaction
            .put_state(
                SESSION,
                &State {
                    step_model: Some("p/b".into()),
                    cache_ttl: Some(current.clone()),
                    cache_ttl_initialized: true,
                    ..State::default()
                },
            )
            .unwrap();
        for (version, model) in [(1, "p/a"), (2, "p/b")] {
            let view = CompactionView::new(
                SESSION,
                version,
                "l1",
                MessageRef {
                    ordinal: 0,
                    mid: "m0".into(),
                },
                vec![ViewRange::keep(0, 1)],
            )
            .with_cache_ttl(CacheTtl::new(model, Some(100), false));
            compaction.intake_ride(&engine, &view, &lin).unwrap();
            assert_eq!(
                compaction.cache_ttl(SESSION).unwrap(),
                Some(if version == 1 {
                    current.clone()
                } else {
                    CacheTtl::new("p/b", Some(100), false)
                })
            );
        }
    }
}
