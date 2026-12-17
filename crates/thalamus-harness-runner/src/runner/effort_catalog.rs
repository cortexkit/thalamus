//! Cache facts from Fusiform, the model catalog service, and invalidate them together.

use super::{
    plan_notes::RunStart, Refusal, RunRecord, Runner, SendRecord, SendState, SessionRecord,
};
use crate::compaction::client::{Error, Transport};
use cortexkit_role_compaction::media::{MediaCount, MediaKind, MediaLimits, MediaLongEdge};
use fusiform_protocol::{CatalogGetResponse, StatusResponse};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

mod rates;
#[cfg(any(test, feature = "test-seams"))]
pub use rates::budget_pricing_tests::PricingCatalog;

const FACT: &str = "capability.effort_change_cache";
const PRESERVED_REASONING: &str = "capability.preserved_reasoning";
const IMAGE_COUNT: &str = "limit.images_per_request";
const COUNTED_KINDS: &str = "limit.images_per_request.counted_kinds";
const IMAGE_EDGE: &str = "limit.image_long_edge_px";
const IMAGE_EDGE_ABOVE: &str = "limit.image_long_edge_px.above_images.";
const REQUEST_BYTES: &str = "limit.request_bytes";
const IMAGE_BYTES: &str = "limit.image_bytes";
const IMAGE_FORMATS: &str = "capability.image_formats";
pub const MODULE: &str = "fusiform";
const POLL: Duration = Duration::from_secs(15 * 60);
const READ_BUDGET: Duration = Duration::from_secs(2);
const RETRY: Duration = Duration::from_secs(15);
const NO_COVERAGE: &str = "no_coverage";

pub struct Catalog {
    transport: Arc<dyn Transport>,
    state: Mutex<State>,
    outage: crate::remote_outage::Outage,
}

pub enum PlaneRead {
    Covered(Box<CatalogGetResponse>),
    Uncovered,
}

#[async_trait::async_trait]
pub trait VersionObserver: Send {
    /// Called once at startup without a version, then after each successful status poll.
    async fn check(&mut self, catalog: &Catalog, version: Option<i64>);
}

#[derive(Clone, Default)]
struct ModelFacts {
    effort_change_cache: bool,
    preserved_reasoning: Option<bool>,
    media: MediaFacts,
}

#[derive(Clone)]
enum ModelRead {
    Answered(ModelFacts),
    Unanswered { preserved_reasoning: Option<bool> },
}

impl ModelRead {
    fn effort(&self) -> bool {
        matches!(self, Self::Answered(facts) if facts.effort_change_cache)
    }

    fn reasoning(&self) -> Option<bool> {
        match self {
            Self::Answered(facts) => facts.preserved_reasoning,
            Self::Unanswered {
                preserved_reasoning,
            } => *preserved_reasoning,
        }
    }

    fn serving(&self, provider: &str, model: &str) -> Option<Box<ServingFacts>> {
        let Self::Answered(facts) = self else {
            return None;
        };
        Some(Box::new(ServingFacts {
            provider: provider.to_owned(),
            model: model.to_owned(),
            preserved_reasoning: facts.preserved_reasoning,
            media: facts.media.clone(),
        }))
    }
}

/// A session's snapshot of the serving route, not a live catalog lookup. Even a
/// successful catalog row with no supported facts must not fill in mid-session.
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub(super) struct ServingFacts {
    pub provider: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preserved_reasoning: Option<bool>,
    #[serde(default)]
    pub media: MediaFacts,
}

impl SessionRecord {
    pub(super) fn serving_facts_for(&self, provider: &str, model: &str) -> Option<&ServingFacts> {
        self.serving_facts
            .as_deref()
            .filter(|facts| facts.provider == provider && facts.model == model)
    }
}

#[derive(Clone)]
enum RunRead {
    Ready(ModelRead),
    Reading(tokio::sync::watch::Receiver<Option<ModelRead>>),
}

impl RunRead {
    fn start(catalog: &Arc<Catalog>, provider: &str, model: &str) -> Self {
        if let Some(facts) = catalog.cached_facts(provider, model) {
            return Self::Ready(ModelRead::Answered(facts));
        }
        let (reply, reading) = tokio::sync::watch::channel(None);
        let (catalog, provider, model) = (catalog.clone(), provider.to_owned(), model.to_owned());
        // A cancelled preflight or first request must not restart a catalog read
        // it already sent. The attempt belongs to the run, not to that caller.
        tokio::spawn(async move {
            reply.send_replace(Some(catalog.model_facts(&provider, &model, true).await));
        });
        Self::Reading(reading)
    }
}

type RouteReads = HashMap<(String, String), RunRead>;

#[derive(Default)]
struct SessionStarts {
    lineage: String,
    runs: HashMap<String, RouteReads>,
    actual: Option<(String, String, String)>,
    unanswered: HashSet<(String, String)>,
    logged: bool,
}

#[derive(Default)]
pub(super) struct MediaStarts(Mutex<HashMap<String, SessionStarts>>);

impl MediaStarts {
    fn for_session<'a>(
        sessions: &'a mut HashMap<String, SessionStarts>,
        reference: &str,
        lineage: &str,
    ) -> &'a mut SessionStarts {
        let state = sessions.entry(reference.to_owned()).or_default();
        if state.lineage != lineage {
            *state = SessionStarts {
                lineage: lineage.to_owned(),
                ..Default::default()
            };
        }
        state
    }

    fn note_answer(
        &self,
        reference: &str,
        lineage: &str,
        provider: &str,
        model: &str,
        read: &ModelRead,
    ) {
        let mut sessions = self.0.lock().unwrap();
        let state = Self::for_session(&mut sessions, reference, lineage);
        if state.logged {
            return;
        }
        let route = (provider.to_owned(), model.to_owned());
        match read {
            ModelRead::Unanswered { .. } => {
                state.unanswered.insert(route);
            }
            ModelRead::Answered(facts) if state.unanswered.remove(&route) => {
                if facts.media != MediaFacts::default() {
                    state.logged = true;
                    state.unanswered.clear();
                    tracing::info!(target: "runner", session = reference, %provider, %model,
                        "media limits arrived after an unanswered catalog read");
                }
            }
            ModelRead::Answered(_) => {}
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, serde::Deserialize, serde::Serialize)]
pub(super) struct MediaFacts {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request: Option<MediaLimits>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_long_edge_px: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_formats: Option<Vec<String>>,
}

impl MediaFacts {
    fn from_catalog(row: Option<&std::collections::BTreeMap<String, Value>>) -> Self {
        let Some(row) = row else {
            return Self::default();
        };
        let number = |name| row.get(name).and_then(Value::as_u64);
        let mut rules = MediaLimits::new();
        if let Some(max) = number(IMAGE_COUNT) {
            let kinds = row.get(COUNTED_KINDS).and_then(|kinds| {
                let mut kinds: Vec<MediaKind> = serde_json::from_value(kinds.clone()).ok()?;
                kinds.sort_unstable();
                kinds.dedup();
                Some(kinds)
            });
            rules = rules.with_count(MediaCount::new(max, kinds));
        }
        let edges: std::collections::BTreeMap<u64, u64> = row
            .iter()
            .filter_map(|(name, value)| {
                Some((
                    name.strip_prefix(IMAGE_EDGE_ABOVE)?.parse().ok()?,
                    value.as_u64()?,
                ))
            })
            .collect();
        if !edges.is_empty() {
            rules = rules.with_long_edge_above(
                edges
                    .into_iter()
                    .map(|(above, px)| MediaLongEdge::new(above, px))
                    .collect(),
            );
        }
        if let Some(bytes) = number(REQUEST_BYTES) {
            rules = rules.with_request_bytes(bytes);
        }
        Self {
            request: (rules != MediaLimits::default()).then_some(rules),
            image_bytes: number(IMAGE_BYTES),
            image_long_edge_px: number(IMAGE_EDGE),
            image_formats: row
                .get(IMAGE_FORMATS)
                .and_then(|value| serde_json::from_value(value.clone()).ok()),
        }
    }
}

#[derive(Default)]
struct ModelRow {
    current: Option<u64>,
    facts: ModelFacts,
    retry: Option<(u64, Instant)>,
    read: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Default)]
struct State {
    version: Option<i64>,
    revision: u64,
    rows: HashMap<String, HashMap<String, ModelRow>>,
    rates: HashMap<String, HashMap<String, Arc<rates::Rates>>>,
}

impl State {
    fn row(&self, provider: &str, model: &str) -> Option<&ModelRow> {
        self.rows.get(provider)?.get(model)
    }

    fn row_mut(&mut self, provider: &str, model: &str) -> &mut ModelRow {
        self.rows
            .entry(provider.to_owned())
            .or_default()
            .entry(model.to_owned())
            .or_default()
    }

    fn reusable(&self, row: &ModelRow, retry_if_away: bool) -> Option<ModelRead> {
        if row.current == Some(self.revision) {
            Some(ModelRead::Answered(row.facts.clone()))
        } else if !retry_if_away
            && row
                .retry
                .is_some_and(|(revision, at)| revision == self.revision && Instant::now() < at)
        {
            // A step can use the last reasoning fact during an outage, but a
            // session must not freeze stale media limits as a catalog answer.
            Some(ModelRead::Unanswered {
                preserved_reasoning: row.facts.preserved_reasoning,
            })
        } else {
            None
        }
    }

    fn clear(&mut self) {
        self.revision = self.revision.wrapping_add(1);
        self.rates.clear();
    }

    fn invalidate(&mut self, version: Option<i64>) {
        if version.is_none_or(|next| self.version.is_none_or(|seen| next > seen)) {
            self.clear();
            self.version = version;
        }
    }

    fn is_current_reply(&self, revision: u64, version: i64) -> bool {
        self.version.is_none_or(|seen| version >= seen)
            && (self.revision == revision || self.version == Some(version))
    }
}

fn catalog_provider<'a>(provider: &'a str, model: &str) -> &'a str {
    // Antigravity's own catalog aliases are under google, never the canonical model
    // from another route. A wire-only model name with no alias row stays unsupported.
    if provider == "google-antigravity" && model.starts_with("antigravity-") {
        "google"
    } else {
        super::provider_names::fleet_provider(provider)
    }
}

fn serving_route<'a>(
    session: &'a SessionRecord,
    run: Option<&'a RunRecord>,
) -> Option<(&'a str, &'a str)> {
    run.and_then(|run| run.model.as_ref())
        .map(|model| (model.provider.as_str(), model.model.as_str()))
        .or_else(|| {
            session
                .host_model
                .as_ref()
                .or(session.launch.model.as_ref())
                .map(|model| (model.provider.as_str(), model.id.as_str()))
        })
}

impl Catalog {
    pub fn new(transport: Arc<dyn Transport>) -> Arc<Self> {
        Arc::new(Self {
            transport,
            state: Mutex::new(State::default()),
            outage: Default::default(),
        })
    }

    pub async fn get(&self, arguments: Value) -> Option<CatalogGetResponse> {
        self.call("catalog.get", arguments).await
    }

    pub async fn get_plane(&self, arguments: Value) -> Option<PlaneRead> {
        let body = tool_call_body("catalog.get", arguments);
        let reply = self
            .transport
            .request_with_refusal(body, READ_BUDGET, Some(NO_COVERAGE))
            .await;
        if matches!(&reply, Err(Error::Refused { code, .. }) if code == NO_COVERAGE) {
            // The catalog answered: it has no facts for this billing plane.
            self.outage.observe("Fusiform", true);
            return Some(PlaneRead::Uncovered);
        }
        self.catalog_answer(reply.ok())
            .map(|reply| PlaneRead::Covered(Box::new(reply)))
    }

    async fn call<T: DeserializeOwned>(&self, name: &str, arguments: Value) -> Option<T> {
        let body = tool_call_body(name, arguments);
        self.catalog_answer(self.transport.request(body, READ_BUDGET).await.ok())
    }

    fn catalog_answer<T: DeserializeOwned>(&self, reply: Option<Vec<u8>>) -> Option<T> {
        let reply = reply.and_then(|reply| serde_json::from_slice(&reply).ok());
        self.outage.observe("Fusiform", reply.is_some());
        reply
    }

    pub(super) fn cached(&self, provider: &str, model: &str) -> Option<bool> {
        let state = self.state.lock().unwrap();
        let row = state.row(catalog_provider(provider, model), model)?;
        (row.current == Some(state.revision)).then_some(row.facts.effort_change_cache)
    }

    fn cached_facts(&self, provider: &str, model: &str) -> Option<ModelFacts> {
        let state = self.state.lock().unwrap();
        let row = state.row(catalog_provider(provider, model), model)?;
        (row.current == Some(state.revision)).then(|| row.facts.clone())
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub(super) async fn supports(&self, provider: &str, model: &str) -> bool {
        self.model_facts(provider, model, true).await.effort()
    }

    fn preserved(&self, provider: &str, model: &str) -> Option<bool> {
        self.state
            .lock()
            .unwrap()
            .row(catalog_provider(provider, model), model)?
            .facts
            .preserved_reasoning
    }

    async fn model_facts(&self, provider: &str, model: &str, retry_if_away: bool) -> ModelRead {
        let provider = catalog_provider(provider, model);
        let reader = {
            let mut state = self.state.lock().unwrap();
            if let Some(facts) = state
                .row(provider, model)
                .and_then(|row| state.reusable(row, retry_if_away))
            {
                return facts;
            }
            Arc::clone(&state.row_mut(provider, model).read)
        };
        let _read = reader.lock().await;
        let revision = {
            let state = self.state.lock().unwrap();
            if let Some(facts) = state
                .row(provider, model)
                .and_then(|row| state.reusable(row, retry_if_away))
            {
                return facts;
            }
            state.revision
        };
        // CatalogGetRequest is deserialize-only; the response type checks the full wire
        // shape before a fact from it can authorize keeping the cached prefix.
        let Some(reply) = self
            .call::<CatalogGetResponse>(
                "catalog.get",
                json!({
                    "provider_id": provider, "model_id": model,
                    "fact_prefixes": &[FACT, PRESERVED_REASONING, IMAGE_COUNT, IMAGE_EDGE, REQUEST_BYTES, IMAGE_BYTES, IMAGE_FORMATS][..],
                }),
            )
            .await
        else {
            let mut state = self.state.lock().unwrap();
            let row = state.row_mut(provider, model);
            row.retry = Some((revision, Instant::now() + RETRY));
            return ModelRead::Unanswered {
                preserved_reasoning: row.facts.preserved_reasoning,
            };
        };
        let facts = reply.models.get(&format!("{provider}/{model}"));
        let fact = |key| {
            facts
                .and_then(|facts| facts.get(key))
                .and_then(Value::as_bool)
        };
        let facts = ModelFacts {
            effort_change_cache: fact(FACT) == Some(true),
            preserved_reasoning: fact(PRESERVED_REASONING),
            media: MediaFacts::from_catalog(facts),
        };
        let mut state = self.state.lock().unwrap();
        // A poll or event can invalidate an in-flight read. Never give a run a true
        // answer from before the latest known catalog version.
        if !state.is_current_reply(revision, reply.catalog_version) {
            return ModelRead::Unanswered {
                preserved_reasoning: state
                    .row(provider, model)
                    .and_then(|row| row.facts.preserved_reasoning),
            };
        }
        state.invalidate(Some(reply.catalog_version));
        let current = state.revision;
        let row = state.row_mut(provider, model);
        row.current = Some(current);
        row.facts = facts.clone();
        row.retry = None;
        ModelRead::Answered(facts)
    }

    async fn poll(&self) -> Option<i64> {
        let status = self
            .call::<StatusResponse>("catalog.status", json!({"polls":1}))
            .await;
        let mut state = self.state.lock().unwrap();
        // Without current status, new runs must try a fresh read rather than reuse true.
        let version = status.map(|status| status.catalog_version);
        state.invalidate(version);
        version
    }

    pub fn start(self: &Arc<Self>, mut observer: Option<Box<dyn VersionObserver>>) {
        // The catalog_changed event reader will also invalidate this cache once
        // ck-bus provisions its consumer from cortexkit-bus-naming's EVENT_CONSUMERS.
        // Until then, status is the only way to learn that a cached answer changed.
        let catalog = Arc::downgrade(self);
        tokio::spawn(async move {
            if let (Some(observer), Some(catalog)) = (&mut observer, catalog.upgrade()) {
                observer.check(&catalog, None).await;
            }
            loop {
                tokio::time::sleep(POLL).await;
                let Some(catalog) = catalog.upgrade() else {
                    break;
                };
                let version = catalog.poll().await;
                if let (Some(observer), Some(version)) = (&mut observer, version) {
                    observer.check(&catalog, Some(version)).await;
                }
            }
        });
    }
}

fn tool_call_body(name: &str, arguments: Value) -> Vec<u8> {
    json!({"name": name, "arguments": arguments})
        .to_string()
        .into_bytes()
}

impl Runner {
    pub fn set_effort_catalog(&self, catalog: Arc<Catalog>) {
        let _ = self.effort_catalog.set(catalog);
    }

    pub(super) fn cached_preserved_reasoning(&self, provider: &str, model: &str) -> Option<bool> {
        self.effort_catalog.get()?.preserved(provider, model)
    }

    pub(super) async fn preserved_reasoning(&self, provider: &str, model: &str) -> Option<bool> {
        self.effort_catalog
            .get()?
            .model_facts(provider, model, false)
            .await
            .reasoning()
    }

    pub(super) fn cached_serving_facts(
        &self,
        provider: &str,
        model: &str,
    ) -> Option<Box<ServingFacts>> {
        ModelRead::Answered(self.effort_catalog.get()?.cached_facts(provider, model)?)
            .serving(provider, model)
    }

    /// Share a run starter's catalog attempt with retries and first-request
    /// reconciliation. An unanswered attempt is still final for this run.
    async fn read_at_run_start(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        session: &SessionRecord,
        run_id: Option<&str>,
        route: (&str, &str),
        catalog: &Arc<Catalog>,
    ) -> Result<ModelRead, Refusal> {
        let (provider, model) = route;
        if let Some(run_id) = run_id {
            let live = self
                .store
                .read(reference, |tx| tx.live_runs::<RunRecord>())?;
            let attempt = {
                let mut sessions = self.media_starts.0.lock().unwrap();
                let state = MediaStarts::for_session(&mut sessions, reference, &session.lineage);
                state
                    .runs
                    .retain(|id, _| live.iter().any(|run| run.run_id == *id));
                state
                    .runs
                    .entry(run_id.to_owned())
                    .or_default()
                    .entry((
                        catalog_provider(provider, model).to_owned(),
                        model.to_owned(),
                    ))
                    .or_insert_with(|| RunRead::start(catalog, provider, model))
                    .clone()
            };
            let mut reading = match attempt {
                RunRead::Ready(read) => return Ok(read),
                RunRead::Reading(reading) => reading,
            };
            if let Some(read) = (*reading.borrow()).clone() {
                return Ok(read);
            }
            let read = self
                .session_io_host(reference, guard, async {
                    reading
                        .wait_for(Option::is_some)
                        .await
                        .ok()
                        .and_then(|read| (*read).clone())
                })
                .await?;
            return Ok(read.unwrap_or(ModelRead::Unanswered {
                preserved_reasoning: None,
            }));
        }
        // A run start retries immediately; only reasoning reads during steps
        // back off. A Pi host start has no provable runner run ID, so its call
        // owns a separate attempt and never uses the previous run's entry.
        if let Some(facts) = catalog.cached_facts(provider, model) {
            return Ok(ModelRead::Answered(facts));
        }
        Ok(self
            .session_io_host(reference, guard, catalog.model_facts(provider, model, true))
            .await?)
    }

    pub(super) async fn freeze_request_serving_facts(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        session: &SessionRecord,
        route: Option<(&str, &str)>,
        start: RunStart,
    ) -> Result<(), Refusal> {
        let Some(catalog) = self.effort_catalog.get() else {
            return Ok(());
        };
        let run = if start == RunStart::Runner {
            self.request_run(reference, session)?
        } else {
            None
        };
        let Some((provider, model)) = route.or_else(|| serving_route(session, run.as_ref())) else {
            return Ok(());
        };
        let run_id = run.as_ref().map(|run| run.run_id.as_str());
        if session.serving_facts_for(provider, model).is_none() {
            let read = self
                .read_at_run_start(
                    reference,
                    guard,
                    session,
                    run_id,
                    (provider, model),
                    catalog,
                )
                .await?;
            // A runner request may have ended while the catalog read was in progress.
            if start == RunStart::Runner
                && self
                    .request_run(reference, session)?
                    .as_ref()
                    .map(|run| run.run_id.as_str())
                    != run_id
            {
                return Ok(());
            }
            if let Some(facts) = read.serving(provider, model) {
                self.store.write(reference, |tx| {
                    if let Some(mut latest) = tx.session::<SessionRecord>()?.filter(|latest| {
                        latest.lineage == session.lineage
                            && latest.serving_facts_for(provider, model).is_none()
                    }) {
                        latest.serving_facts = Some(facts);
                        tx.put_session(&latest, self.now())?;
                    }
                    Ok(())
                })?;
            }
            self.media_starts
                .note_answer(reference, &session.lineage, provider, model, &read);
        }
        if let Some(run_id) = run_id {
            let mut sessions = self.media_starts.0.lock().unwrap();
            MediaStarts::for_session(&mut sessions, reference, &session.lineage).actual =
                Some((run_id.to_owned(), provider.to_owned(), model.to_owned()));
        }
        Ok(())
    }

    pub(super) fn request_serving_facts<'a>(
        &self,
        reference: &str,
        session: &'a SessionRecord,
        run_id: Option<&str>,
        fallback: Option<(&str, &str)>,
    ) -> Option<&'a ServingFacts> {
        if session.harness == super::host::PI {
            // Pi reports its new run's route before the runner necessarily
            // observes the previous run's end.
            if let Some((provider, model)) = session
                .change
                .last_request
                .as_ref()
                .and_then(|mark| mark.route.as_deref())
                .and_then(|route| route.split_once('/'))
            {
                return session.serving_facts_for(provider, model);
            }
        } else if let Some(run_id) = run_id {
            if let Some((_, provider, model)) = self
                .media_starts
                .0
                .lock()
                .unwrap()
                .get(reference)
                .filter(|state| state.lineage == session.lineage)
                .and_then(|state| state.actual.as_ref())
                .filter(|(id, _, _)| id == run_id)
            {
                return session.serving_facts_for(provider, model);
            }
        }
        fallback.and_then(|(provider, model)| session.serving_facts_for(provider, model))
    }

    /// Whether the run `session_ref`'s next request belongs to froze
    /// `capability.effort_change_cache` as true when it started. A host whose own
    /// request path must hold the request-level effort steady for the cache (Claude
    /// Code's gateway) reads it per request. False with no live run, no fact, or a store
    /// that can't be read: the request then goes out as the host wrote it.
    pub fn run_keeps_cache_on_effort(&self, session_ref: &str) -> bool {
        let Ok(Some(session)) = self.session(session_ref) else {
            return false;
        };
        self.request_run(session_ref, &session)
            .ok()
            .flatten()
            .and_then(|run| run.effort_change_cache)
            == Some(true)
    }

    /// Intake must not wait on Fusiform or release the session lock to read it.
    /// An uncached fact stays absent, so a later effort change assumes the cache is lost.
    pub(super) fn person_effort_fact(&self, session: &SessionRecord) -> Option<bool> {
        let catalog = self.effort_catalog.get()?;
        let route = session
            .host_model
            .as_ref()
            .or(session.launch.model.as_ref())?;
        catalog.cached(&route.provider, &route.id)
    }

    /// Freeze just before the starter's delivery can reach the host. A queued send
    /// has not started, and a retry or a steer must not replace an existing answer.
    pub(super) async fn freeze_run_effort_fact(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        session: &SessionRecord,
        send: &SendRecord,
    ) -> Result<bool, Refusal> {
        let Some(catalog) = self.effort_catalog.get() else {
            return Ok(true);
        };
        let Some(run) = self
            .store
            .snapshot(session_ref, |tx| tx.run::<RunRecord>(&send.run_id))?
            .filter(|run| {
                run.state == "pending"
                    && run.send_id == send.send_id
                    && run.effort_change_cache.is_none()
            })
        else {
            return Ok(true);
        };
        let model = serving_route(session, Some(&run));
        let read = match model {
            Some(route) => Some(
                self.read_at_run_start(
                    session_ref,
                    guard,
                    session,
                    Some(&run.run_id),
                    route,
                    catalog,
                )
                .await?,
            ),
            None => None,
        };
        // A cache miss releases the session lock. Do not authorize a handoff from
        // a send retracted or replaced while the catalog read was in progress.
        let (ready, media_start) = self.store.write(session_ref, |tx| {
            if !tx.send::<SendRecord>(&send.send_id)?.is_some_and(|stored| {
                stored.state == SendState::Accepted
                    && stored.delivery_id == send.delivery_id
                    && stored.delivered.is_none()
            }) {
                return Ok((false, false));
            }
            let Some(mut current) = tx
                .run::<RunRecord>(&run.run_id)?
                .filter(|current| current.state == "pending" && current.lineage == run.lineage)
            else {
                return Ok((false, false));
            };
            if current.effort_change_cache.is_none() {
                current.effort_change_cache = Some(read.as_ref().is_some_and(ModelRead::effort));
                tx.put_run(&current.run_id, &current)?;
            }
            if let (Some((provider, model)), Some(read), Some(mut latest)) =
                (model, &read, tx.session::<SessionRecord>()?)
            {
                // Interrupt preflights may run before the preceding run ends.
                // Reconciliation can publish this attempt after the new run starts.
                let starts_now = tx
                    .live_runs::<RunRecord>()?
                    .into_iter()
                    .find(|live| live.lineage == latest.lineage)
                    .is_some_and(|live| live.run_id == run.run_id);
                if starts_now && latest.serving_facts_for(provider, model).is_none() {
                    if let Some(facts) = read.serving(provider, model) {
                        latest.serving_facts = Some(facts);
                        tx.put_session(&latest, self.now())?;
                    }
                    return Ok((true, true));
                }
            }
            Ok((true, false))
        })?;
        if let (true, Some((provider, model)), Some(read)) = (media_start, model, &read) {
            self.media_starts
                .note_answer(session_ref, &session.lineage, provider, model, read);
        }
        Ok(ready)
    }
}

#[cfg(any(test, feature = "test-seams"))]
pub mod tests;
