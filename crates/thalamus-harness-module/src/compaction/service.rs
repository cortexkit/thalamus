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
        setup::{SetupAnswer, SetupRequest},
        view::CompactionView,
    },
    opencode::{self, OpenCode, Overflow, WrittenMarker},
    publisher,
    source::{EntrySource, LineageFacts},
};
use crate::bridge::shim::Edit as ShimEdit;
use cortexkit_role_llm_runner::errors::ContextCeilingDetail;
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use thalamus_runner_core::compaction::{
    contract::notice::NoticeDescent,
    notice::message_digest,
    rides::{Action, Clock as RideClock, Machine, RideCall, Waiting},
    Boundary, Edit, Engine, NoticeInput, Plan, SignedPolicy, SourceStep,
};
use thalamus_runner_core::{NewPart, PartKind, TagLedger};

pub const NAMESPACE: &str = "harness_compaction";
pub const MIGRATION_VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[Migration] = &[Migration {
    version: MIGRATION_VERSION,
    statements: "CREATE TABLE harness_compaction_state (
        session_ref TEXT PRIMARY KEY, state TEXT NOT NULL
    );",
}];

/// How long Setup and `view.get` may take before they count as unavailable.
pub const SETUP_BUDGET: Duration = Duration::from_secs(20);
pub const VIEW_GET_BUDGET: Duration = Duration::from_secs(10);
/// The model step's own work besides a ceiling hold: the shim's base budget.
pub const STEP_BASE_MS: u64 = 30_000;
/// A ceiling hold re-checks for a newly delivered view this often.
const HOLD_POLL: Duration = Duration::from_millis(250);
/// When the runner itself finds its tag records behind its session record, new
/// numbers start this far above the recorded floor: one ingest can hand out numbers
/// before the floor is next recorded.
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

/// Setup's recorded answer: frozen for the session once recorded.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Setup {
    pub initial: CompactionMessage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ceiling: Option<CeilingPolicy>,
}

/// What the runner's own session record keeps about compaction. It lives beside the
/// transcript, outside this service's tables, so a lost or scrubbed tag ledger or
/// view store is detectable against it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionCompaction {
    pub item: Item,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup: Option<Setup>,
    /// The highest tag number this session is known to have handed out.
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
#[derive(Clone, Debug, PartialEq)]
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
    overflow: Option<OverflowHold>,
    #[serde(default)]
    ceiling: Option<ContextCeilingDetail>,
    #[serde(default)]
    marker: Option<MarkerRecord>,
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
    /// Added to every estimate, so the ceiling sees the request the provider sees.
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
    /// Learn the overhead from the newest measured response to a request this runner
    /// sent: the whole request the provider measured minus the text estimate that
    /// request went out under. A response without a real reading changes nothing; the
    /// overhead learned before stands.
    fn learn_overhead(&mut self, facts: &LineageFacts) {
        let Some(sent) = self.sent else {
            return;
        };
        if let Some((_, measured)) = facts.measured_input(sent.entries) {
            self.overhead = Some(measured.saturating_sub(sent.text_tokens));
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

/// The provider route a session's provider is reached on.
pub trait Routes: Send + Sync {
    fn client(&self, provider: &str, project_root: &str) -> Client;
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
pub struct Lineage<'a> {
    pub session_ref: &'a str,
    pub lineage: &'a str,
    pub source: &'a dyn EntrySource,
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
    ledger: TagLedger,
    engines: Mutex<HashMap<String, Arc<Engine>>>,
    routes: Arc<dyn Routes>,
    bus: Arc<dyn publisher::Bus>,
    holds: Mutex<HashMap<String, Waiting>>,
    described: Mutex<std::collections::HashSet<String>>,
    clock: crate::runner::Clock,
}

fn store_error(error: impl std::fmt::Display) -> crate::Error {
    error.to_string().into()
}

/// The Setup request's session-level inputs.
pub struct SetupInput<'a> {
    pub session_ref: &'a str,
    pub session: &'a str,
    pub project_root: &'a str,
    pub model: &'a str,
    pub variant: Option<&'a str>,
    pub lineage: Option<&'a str>,
    pub newest: Option<MessageRef>,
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

struct Ride<'a>(&'a Client);
impl RideCall for Ride<'_> {
    async fn call(&self, request: RideRequest) -> Result<RideAnswer, ()> {
        self.0.ride_checked(&request).await.map_err(|_| ())
    }
}

/// The plan Setup's initial message renders as: its replacement in place of its range.
fn initial_plan(initial: &CompactionMessage) -> Plan {
    let mut plan = Plan::default();
    if !initial.replacement.is_empty() || initial.range.from < initial.range.to {
        plan.edits.push(Edit::ReplaceRange {
            from: initial.range.from,
            to: initial.range.to,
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

impl Compaction {
    pub fn open(
        store: Arc<SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        routes: Arc<dyn Routes>,
        bus: Arc<dyn publisher::Bus>,
        clock: crate::runner::Clock,
    ) -> Result<Arc<Self>, crate::Error> {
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
            ledger: TagLedger::from_shared(store.clone(), high_water.clone())?,
            high_water,
            store,
            engines: Mutex::new(HashMap::new()),
            routes,
            bus,
            holds: Mutex::new(HashMap::new()),
            described: Mutex::new(Default::default()),
            clock,
        }))
    }

    pub fn ledger(&self) -> &TagLedger {
        &self.ledger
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

    /// The reason the last model step was refused, while it stands.
    pub fn step_refusal(&self, session_ref: &str) -> Option<StepRefusal> {
        self.state(session_ref).ok()?.refused_step
    }

    /// A ceiling refusal still standing for the session. A newer view clears it.
    pub fn ceiling(&self, session_ref: &str) -> Option<ContextCeilingDetail> {
        self.state(session_ref).ok()?.ceiling
    }

    /// Call Setup. Every answer is named: `ready` records the initial message and the
    /// ceiling; `refuse` ends the run with the provider's role code; no answer ends it
    /// with `compaction_unavailable`. A provider whose `role.describe` lacks a required
    /// op is never sent Setup.
    pub async fn setup(
        &self,
        record: &SessionCompaction,
        input: SetupInput<'_>,
    ) -> Result<Setup, SetupFailure> {
        let unavailable = |reason: String| SetupFailure {
            code: cortexkit_role_llm_runner::errors::provider_codes::COMPACTION_UNAVAILABLE.into(),
            reason,
            provider_code: None,
        };
        let client = self
            .routes
            .client(&record.item.provider, input.project_root);
        let described = self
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
        // The window and output limits Setup reports come from this record; a record
        // that cannot be read must not turn into a request claiming no limits.
        let state = self.state(input.session_ref).map_err(|error| {
            tracing::warn!(target: "compaction", reason = "setup_state_unreadable", error = %error, "Setup not sent");
            unavailable("the session's compaction state is unreadable".into())
        })?;
        // The runner declares how its entries are serialized; a plan naming another
        // profile asks for entries this runner does not serve.
        let mut params = record.item.params.clone();
        match params.get(super::SERIALIZER_PROFILE_PARAM) {
            None => {
                params.insert(
                    super::SERIALIZER_PROFILE_PARAM.into(),
                    super::SERIALIZER_PROFILE.into(),
                );
            }
            Some(profile) if profile == super::SERIALIZER_PROFILE => {}
            Some(_) => {
                return Err(unavailable(format!(
                    "the plan names a serializer profile this runner does not serve; it serves {}",
                    super::SERIALIZER_PROFILE
                )))
            }
        }
        let mut request = SetupRequest::new(
            input.session,
            "opencode",
            uuid::Uuid::new_v4().to_string(),
            record.item.composition.clone(),
            input.model,
            (self.clock)(),
        )
        .with_item(record.item.preset.clone(), params)
        .with_model_details(input.variant.map(str::to_owned), state.window, state.output);
        if let Some(lineage) = input.lineage {
            request = request.with_lineage(lineage);
        }
        if let Some(newest) = input.newest {
            request = request.with_newest(newest);
        }
        match client.setup(&request, SETUP_BUDGET).await {
            Ok(SetupAnswer::Ready {
                initial, ceiling, ..
            }) => Ok(Setup { initial, ceiling }),
            Ok(SetupAnswer::Refuse {
                code,
                reason,
                provider_code,
                ..
            }) => Err(SetupFailure {
                code: code.as_str().to_owned(),
                reason,
                provider_code,
            }),
            Err(error) => Err(unavailable(format!("compaction.setup failed: {error:?}"))),
        }
    }
}

impl Compaction {
    /// Tag every entry not yet tagged and announce the newest entry, after the runner
    /// made the entries durable. Both are idempotent, so a crash between the
    /// transcript write and either step is finished by the next call. `transition`
    /// names the lineage this one replaced, when the runner moved lineage because the
    /// host's history changed: the entries the two share already carry their tags.
    pub async fn ingest(
        &self,
        lin: Lineage<'_>,
        record: &mut SessionCompaction,
        transition: Option<&Transition<'_>>,
    ) -> Result<(), crate::Error> {
        let mut state = self.state(lin.session_ref)?;
        let count = lin.count();
        // A provider overflow is looked for among every entry tagging covers on this
        // lineage, including the shared prefix of a replaced lineage.
        let scan_from = self.start_lineage(&mut state, &lin, transition, true);
        let engine = self.engine(lin.session_ref)?;
        for (_, message) in lin.source.messages(state.tagged)? {
            self.tag(lin.session_ref, lin.lineage, &message)?;
        }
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
        record.tag_floor = record
            .tag_floor
            .max(self.ledger.high_water(lin.session_ref)?);
        state.learn_overhead(&facts);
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
        self.publish(&engine).await;
        Ok(())
    }

    /// Point the tag cursor at `lin`'s lineage. On a new lineage tagging restarts after
    /// the entries a replaced lineage shared with it, which kept their tags when the
    /// lineage changed; returns the position tagging started from before that.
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

    /// Tag every entry not yet tagged in a session without a compaction provider: the
    /// same ledger and the same tagging as [`Self::ingest`], without notices or views,
    /// since every runner session's parts carry tags whether or not anything compacts
    /// it.
    pub fn tag_session(
        &self,
        lin: &Lineage<'_>,
        transition: Option<&Transition<'_>>,
    ) -> Result<(), crate::Error> {
        let mut state = self.state(lin.session_ref)?;
        let count = lin.count();
        self.start_lineage(&mut state, lin, transition, false);
        if state.tagged >= count {
            return Ok(());
        }
        for (_, message) in lin.source.messages(state.tagged)? {
            self.tag(lin.session_ref, lin.lineage, &message)?;
        }
        state.tagged = count;
        self.put_state(lin.session_ref, &state)
    }

    /// The shim edits that render the tags of a session without a compaction
    /// provider whose plan sets `render_tags`: the views engine's own tag rendering
    /// over an empty plan, so the prefixes and the first-render choices for model text
    /// are exactly those of a compacted session.
    pub fn render_tags_only(&self, lin: &Lineage<'_>) -> Result<Rendered, crate::Error> {
        self.ready(lin)?;
        let engine = self.engine(lin.session_ref)?;
        let facts = lin.source.facts(lin.count())?;
        let (provider, _) = lin.step_model(&facts)?;
        let plan = engine
            .prepare_initial_from(
                SourceStep {
                    lineage: lin.lineage,
                    source: lin.source,
                    ledger: &self.ledger,
                    render_tags: true,
                    provider: &provider,
                    render_assistant_text_tags: true,
                    harness: &OpenCode,
                    signed_policy: SignedPolicy::StripCompletedOrDefer,
                    revert_below: 0,
                },
                Plan::default(),
            )
            .map_err(store_error)?;
        let edits = lin.source.render(&plan, None)??;
        #[cfg(feature = "runner-crash-hooks")]
        super::model_capture::record_step(lin.session_ref, &lin.source.messages(0)?, &plan, None);
        Ok(Rendered {
            version: rendered_version(&edits),
            edits,
        })
    }

    /// Tags every taggable part of one entry through the session's tag ledger, and
    /// answers each tagged part's index with its tag. Idempotent: a part offered again
    /// unchanged keeps the tag it was first given.
    pub(crate) fn tag(
        &self,
        session_ref: &str,
        lineage: &str,
        message: &Value,
    ) -> Result<Vec<(u32, thalamus_runner_core::Tag)>, crate::Error> {
        let mid = message["info"]["id"].as_str().ok_or("message_id_missing")?;
        let mut tags = Vec::new();
        for (index, part) in message["parts"]
            .as_array()
            .ok_or("message_parts_missing")?
            .iter()
            .enumerate()
        {
            let Some((kind, text)) = opencode::taggable(part) else {
                continue;
            };
            let digest = super::contract::digest::content_digest(part);
            let index = u32::try_from(index)?;
            let tag = self.ledger.assign(
                session_ref,
                lineage,
                NewPart {
                    mid,
                    part: index,
                    kind: &kind,
                    digest: &digest,
                    content: text,
                },
            )?;
            tags.push((index, tag));
        }
        Ok(tags)
    }

    /// The `{part, tag}` rows of one read entry: every part, tagged or not.
    pub fn part_tags(
        &self,
        session_ref: &str,
        lineage: &str,
        message: &Value,
    ) -> Result<Vec<cortexkit_role_llm_runner::tags::PartTag>, crate::Error> {
        let mid = message["info"]["id"].as_str().ok_or("message_id_missing")?;
        let parts = message["parts"].as_array().ok_or("message_parts_missing")?;
        self.stored_part_tags(
            session_ref,
            lineage,
            mid,
            parts.iter().map(|part| {
                opencode::taggable(part)
                    .map(|(kind, _)| (kind, super::contract::digest::content_digest(part)))
            }),
        )
    }

    /// [`Self::part_tags`] from each part's tag kind and content digest, as an entry's
    /// descriptor record stores them, for a read that does not load the message body.
    /// `parts` yields one item per part in order: `None` for a part that carries no tag.
    pub fn stored_part_tags(
        &self,
        session_ref: &str,
        lineage: &str,
        mid: &str,
        parts: impl Iterator<Item = Option<(PartKind, String)>>,
    ) -> Result<Vec<cortexkit_role_llm_runner::tags::PartTag>, crate::Error> {
        use cortexkit_role_llm_runner::tags::PartTag;
        let rows = self.ledger.lineage_rows(session_ref, lineage, mid)?;
        parts
            .enumerate()
            .map(|(index, part)| {
                let Some((kind, digest)) = part else {
                    return Ok(PartTag::untagged(index.to_string()));
                };
                let row = rows
                    .iter()
                    .find(|row| {
                        row.part as usize == index && row.kind == kind && row.digest == digest
                    })
                    .ok_or("tag_assignments_not_ready")?;
                Ok(PartTag::tagged(index.to_string(), row.tag.to_string()))
            })
            .collect()
    }

    /// Missing assignments mean ingestion must be retried. Do not freeze an
    /// assistant's choice to omit a prefix merely because its tag is not ready yet,
    /// even when this request does not render prefixes. Entries the lineage's tag
    /// cursor covers were tagged before it advanced; only the entries after it are
    /// checked against the ledger.
    pub fn ready(&self, lin: &Lineage<'_>) -> Result<(), crate::Error> {
        let state = self.state(lin.session_ref)?;
        let start = if state.lineage.as_deref() == Some(lin.lineage) {
            state.tagged.min(lin.count())
        } else {
            0
        };
        for (_, message) in lin.source.messages(start)? {
            self.part_tags(lin.session_ref, lin.lineage, &message)?;
        }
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
        let Some(through) = count.checked_sub(1) else {
            return Ok(());
        };
        let message = lin.source.message(through)?.ok_or("notice_entry_missing")?;
        let facts = lin.source.facts(count)?;
        let (_, model) = lin.step_model(&facts)?;
        let usage = facts
            .usage
            .map(|(input, read, write, output)| LastUsage::new(input, read, write, output));
        let est = state.request_size(facts.chars.div_ceil(4));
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
                let shared = transition.kept.min(count);
                let descends_from = match shared.checked_sub(1) {
                    Some(last) => {
                        let message = lin.source.message(last)?.ok_or("notice_entry_missing")?;
                        Some(NoticeDescent::new(
                            transition.from,
                            last,
                            message_digest(&message),
                        ))
                    }
                    None => None,
                };
                engine.record_notice_once_descended(batch, input, descends_from)
            }
            None => engine.record_notice_once(batch, input),
        }
        .map_err(store_error)?;
        Ok(())
    }

    /// Publish every recorded notice in order. A bus outage leaves them recorded; the
    /// next write or step publishes them with the same sequence numbers.
    async fn publish(&self, engine: &Engine) {
        if let Err(error) = publisher::replay(engine, self.bus.as_ref()).await {
            tracing::warn!(target: "compaction", reason = "notice_publish_failed", error = %error, "advance notice stays recorded for the next publish");
        }
    }

    /// Republish any recorded notice of every session, after a restart or reconnect.
    pub async fn republish(&self, session_ref: &str) {
        if let Ok(engine) = self.engine(session_ref) {
            self.publish(&engine).await;
        }
    }

    /// Whether the session's tag, notice or view records are behind what its own record
    /// says it used: they were lost or scrubbed, and the session must continue on a
    /// new lineage.
    pub fn state_lost(
        &self,
        session_ref: &str,
        record: &SessionCompaction,
    ) -> Result<bool, crate::Error> {
        let engine = self.engine(session_ref)?;
        Ok(self.ledger.high_water(session_ref)? < record.tag_floor
            || engine.seq() < record.notice_floor
            || engine.high_water() < record.applied_floor)
    }

    /// Drop every remaining tag, view and notice record of a session whose records were
    /// lost, and continue numbering strictly above the proven floors: the next tag is
    /// above `floors.tag` and the next notice above `floors.notice_seq`. The session then
    /// renders Setup's initial message until a newer view applies.
    pub fn continue_after_loss(
        &self,
        session_ref: &str,
        floors: &LostFloors,
        record: &mut SessionCompaction,
    ) -> Result<(), crate::Error> {
        self.erase(session_ref)?;
        let tag = floors.tag.max(record.tag_floor);
        record.tag_floor = self.ledger.raise_floor(session_ref, tag)?;
        let seq = floors.notice_seq.max(record.notice_floor);
        self.engine(session_ref)?
            .raise_seq(seq)
            .map_err(store_error)?;
        record.notice_floor = seq;
        record.applied_floor = 0;
        Ok(())
    }

    /// The host's history changed: keep the tags of the byte-identical prefix.
    pub fn lineage_changed(
        &self,
        session_ref: &str,
        old: &str,
        new: &str,
        keep: &[String],
    ) -> Result<(), crate::Error> {
        self.ledger.reset_lineage(session_ref, old, new, keep)?;
        Ok(())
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
        self.ledger.erase_session(session_ref)?;
        self.store.with_conn_fenced(|conn| {
            conn.execute(
                "DELETE FROM harness_compaction_state WHERE session_ref=?1",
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
    pub project_root: &'a str,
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
                StepOutcome::Unavailable("compaction_step_failed")
            }
        }
    }

    async fn step_inner(
        &self,
        input: StepInput<'_>,
        record: &mut SessionCompaction,
    ) -> Result<StepOutcome, crate::Error> {
        let StepInput { lin, project_root } = input;
        let Some(setup) = record.setup.clone() else {
            return Ok(StepOutcome::Unavailable("compaction_setup_missing"));
        };
        let engine = self.engine(lin.session_ref)?;
        let facts = lin.source.facts(lin.count())?;
        let (provider, model) = lin.step_model(&facts)?;
        let client = self.routes.client(&record.item.provider, project_root);
        let mut state = self.state(lin.session_ref)?;
        state.learn_overhead(&facts);
        // A changed model rewrites the cached prefix anyway: give the provider a short
        // chance to compact it now.
        if state.step_model.as_deref().is_some_and(|m| m != model) {
            let _ = engine.queue_event(super::contract::notice::Event::ModelChange, false);
            let mut machine = Machine::new(lin.session_ref, setup.ceiling.clone(), None)?;
            let clock = Monotonic(tokio::time::Instant::now());
            if let Ok(Action::Ride(request)) = machine.rewrite(&clock, RideCause::ModelChange) {
                if let Some(view) = machine.ride(&clock, &Ride(&client), request).await {
                    self.intake_ride(&engine, &view, &lin)?;
                }
            }
        }
        // Model text is prefixed only where its text part carries no provider state;
        // the OpenCode harness decides that per part (`carries_provider_state`).
        let render_assistant = true;
        let (mut plan, mut version) =
            self.boundary(&engine, &lin, &setup, record, &provider, render_assistant)?;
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
                if let Some(view) = machine.ride(&clock, &Ride(&client), request).await {
                    self.intake_ride(&engine, &view, &lin)?;
                }
                loop {
                    (plan, version) =
                        self.boundary(&engine, &lin, &setup, record, &provider, render_assistant)?;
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
        let marker = state.marker.as_ref().map(|m| &m.written);
        let edits = lin.source.render(&plan, marker)??;
        // Test builds record the model input this step renders, for the conformance
        // kit; a step under a view has no nameable replacement source and is skipped.
        #[cfg(feature = "runner-crash-hooks")]
        if version.is_none() {
            super::model_capture::record_step(
                lin.session_ref,
                &lin.source.messages(0)?,
                &plan,
                Some(&setup.initial),
            );
        }
        self.put_state(lin.session_ref, &state)?;
        self.publish(&engine).await;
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
        record: &SessionCompaction,
        provider: &str,
        render_assistant: bool,
    ) -> Result<(Plan, Option<u64>), crate::Error> {
        self.ready(lin)?;
        let step = || SourceStep {
            lineage: lin.lineage,
            source: lin.source,
            ledger: &self.ledger,
            render_tags: record.item.render_tags,
            provider,
            render_assistant_text_tags: render_assistant,
            harness: &OpenCode,
            signed_policy: SignedPolicy::StripCompletedOrDefer,
            revert_below: 0,
        };
        Ok(match engine.step_from(step()).map_err(store_error)? {
            Boundary::View { version, plan, .. } => (plan, Some(version)),
            Boundary::Initial => (
                engine
                    .prepare_initial_from(step(), initial_plan(&setup.initial))
                    .map_err(store_error)?,
                None,
            ),
        })
    }

    /// A ride's view is a candidate like a fetched one: checked in the contract's
    /// order and stored before the boundary applies it.
    fn intake_ride(
        &self,
        engine: &Engine,
        view: &CompactionView,
        lin: &Lineage<'_>,
    ) -> Result<(), crate::Error> {
        engine
            .intake_from(&ViewReady::for_view(view), view, lin.lineage, lin.source, 0)
            .map_err(store_error)?;
        Ok(())
    }

    /// Fetch and store the view a `view_ready` event announced, then acknowledge it.
    /// `lin` is absent for a session this runner does not hold, or whose provider is not
    /// the event's publisher: such an event is acknowledged without a fetch.
    pub async fn receive(
        &self,
        delivery: &dyn super::consumer::Delivery,
        lin: Option<(Lineage<'_>, &str, &str)>,
    ) -> Result<(), crate::Error> {
        match lin {
            Some((lin, provider, project_root)) if provider == delivery.provider() => {
                let engine = self.engine(lin.session_ref)?;
                let client = self.routes.client(provider, project_root);
                super::consumer::receive_from(
                    delivery,
                    &client,
                    Some((&engine, lin.lineage, lin.source, 0)),
                )
                .await?;
                let mut state = self.state(lin.session_ref)?;
                if state.ceiling.take().is_some() {
                    self.put_state(lin.session_ref, &state)?;
                }
                Ok(())
            }
            _ => {
                delivery.ack().await?;
                Ok(())
            }
        }
    }

    /// The applied view's cut, when OpenCode's native marker for it is still unwritten:
    /// `(version, cut_id, through_ordinal)`. Nothing before the view applied.
    pub fn marker_due(
        &self,
        session_ref: &str,
    ) -> Result<Option<(u64, String, u64)>, crate::Error> {
        let engine = self.engine(session_ref)?;
        let Some((version, Some(cut))) = engine.applied() else {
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
        let engine = self.engine(session_ref)?;
        let outcome = if written.is_some() {
            super::contract::notice::MarkerOutcome::Applied
        } else {
            super::contract::notice::MarkerOutcome::Unknown
        };
        engine
            .marker_outcome(version, cut_id, outcome)
            .map_err(store_error)?;
        let mut state = self.state(session_ref)?;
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
}
