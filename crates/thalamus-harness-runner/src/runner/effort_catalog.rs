//! Cache facts from Fusiform, the model catalog service, and invalidate them together.

use super::{
    catalog_trust::TrustState, plan_notes::RunStart, Refusal, RunRecord, Runner, SendRecord,
    SendState, SessionRecord,
};
use crate::compaction::client::{Error, Transport};
use cortexkit_role_compaction::media::{MediaCount, MediaKind, MediaLimits, MediaLongEdge};
use cortexkit_role_llm_runner::errors::CATALOG_WITHDRAWN;
use fusiform_protocol::{CatalogGetResponse, CatalogTrust, StatusResponse};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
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
const INPUT_MODALITIES: &str = "capability.input_modalities";
const EFFORT_OPTIONS: &str = "capability.reasoning_options";
const EFFORT_DEFAULT: &str = "capability.reasoning_default";
const ROUTE_EFFORT_DEFAULT: &str = "route.reasoning_default";
pub const MODULE: &str = "fusiform";
/// How often the catalog's version and trust state are asked for.
pub const POLL: Duration = Duration::from_secs(15 * 60);
/// How soon it is asked again while it doesn't answer, or serves only its first part.
const POLL_INCOMPLETE: Duration = Duration::from_secs(15);
const READ_BUDGET: Duration = Duration::from_secs(2);
/// How long one page of the model list may take. Only the refresh in the background reads
/// pages, and what waits for that refresh has a limit of its own.
const PAGE_BUDGET: Duration = Duration::from_secs(30);
const RETRY: Duration = Duration::from_secs(15);
const NO_COVERAGE: &str = "no_coverage";

pub struct Catalog {
    transport: Arc<dyn Transport>,
    state: Mutex<State>,
    outage: crate::remote_outage::Outage,
    trust: std::sync::OnceLock<Arc<dyn TrustState>>,
}

/// What a status answer said that readers of the catalog act on.
pub struct Status {
    pub version: i64,
    /// A new computer's catalog serves the current models first and adds the rest about a
    /// minute later, with a higher version.
    pub incomplete: bool,
    /// Absent from a Model Catalog that can't withdraw a catalog.
    pub trust: Option<CatalogTrust>,
}

/// A status answer with the member that `StatusResponse` doesn't have yet.
#[derive(Deserialize)]
struct StatusAnswer {
    #[serde(flatten)]
    status: StatusResponse,
    #[serde(default)]
    history_loading: bool,
}

pub enum PlaneRead {
    Covered(Box<CatalogGetResponse>),
    Uncovered,
}

#[async_trait::async_trait]
pub trait VersionObserver: Send {
    /// Called at startup and after each status poll, with what it answered. Without an
    /// answer it is called only at startup.
    async fn check(&mut self, catalog: &Catalog, status: Option<Status>);
}

#[derive(Clone, Default)]
struct ModelFacts {
    /// The catalog trust id the facts were read under.
    trust_id: Option<String>,
    effort_change_cache: bool,
    preserved_reasoning: Option<bool>,
    media: MediaFacts,
    temperature: super::temperature::Range,
    persistent_reasoning: bool,
    change_costs: Arc<ChangeFacts>,
}

/// Extra catalog facts kept in memory for the model-change read. Not part of a session's
/// frozen serving facts: the read asks about a model the session may not have used.
#[derive(Clone, Default)]
pub(super) struct ChangeFacts {
    pub input: Option<u64>,
    pub context: Option<u64>,
    pub output: Option<u64>,
    pub modalities: Option<Vec<String>>,
    pub efforts: Option<Vec<String>>,
    pub default_effort: Option<String>,
    pub counted_media_max: Option<u64>,
    pub media: MediaFacts,
    pub keeps_cache: Option<bool>,
}

impl ChangeFacts {
    fn from_catalog(row: Option<&BTreeMap<String, Value>>, media: MediaFacts) -> Self {
        let Some(row) = row else {
            return Self::default();
        };
        let number = |name| row.get(name).and_then(Value::as_u64);
        let effort_option = |v: &Value| v["type"] == "effort";
        Self {
            input: number("limit.input"),
            context: number("limit.context"),
            output: number("limit.output"),
            modalities: row
                .get(INPUT_MODALITIES)
                .and_then(|v| serde_json::from_value(v.clone()).ok()),
            efforts: row
                .get(EFFORT_OPTIONS)
                .and_then(Value::as_array)
                .and_then(|options| {
                    options
                        .iter()
                        .find(|option| effort_option(option))
                        .and_then(|v| serde_json::from_value(v["values"].clone()).ok())
                }),
            default_effort: row
                .get(ROUTE_EFFORT_DEFAULT)
                .and_then(Value::as_str)
                .or_else(|| row.get(EFFORT_DEFAULT).filter(|v| effort_option(v))?["value"].as_str())
                .map(str::to_owned),
            counted_media_max: number(IMAGE_COUNT),
            media,
            keeps_cache: row.get(FACT).and_then(Value::as_bool),
        }
    }
}

#[derive(Clone)]
enum ModelRead {
    Answered(Arc<ModelFacts>),
    Unanswered { preserved_reasoning: Option<bool> },
}

impl ModelRead {
    fn effort(&self) -> bool {
        matches!(self, Self::Answered(facts) if facts.effort_change_cache)
    }

    fn temperature(&self) -> super::temperature::Range {
        match self {
            Self::Answered(facts) => facts.temperature,
            Self::Unanswered { .. } => Default::default(),
        }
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
            trust_id: facts.trust_id.clone(),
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
    /// The catalog trust id the facts were read under. They are replaced at the next run's
    /// start once it isn't the trusted one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust_id: Option<String>,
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
    facts: Arc<ModelFacts>,
    retry: Option<(u64, Instant)>,
    read: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Default)]
struct State {
    version: Option<i64>,
    /// The trust id the cached answers were read under. Nothing is cached yet when none
    /// was recorded.
    read_under: Option<Option<String>>,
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

    /// Forget every answer, also the last ones an outage could still serve: they came from
    /// a catalog that isn't the trusted one any more.
    fn forget(&mut self) {
        self.clear();
        self.read_under = None;
        for row in self.rows.values_mut().flat_map(HashMap::values_mut) {
            row.current = None;
            row.facts = Arc::default();
        }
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
    match provider {
        "google-antigravity" if model.starts_with("antigravity-") => "google",
        // Routing tells a paid key's models from a plan's by the provider. The catalog knows
        // each model once, under its maker.
        super::provider_names::OPENAI_PLATFORM => "openai",
        super::provider_names::ANTHROPIC_PLATFORM => "anthropic",
        _ => super::provider_names::fleet_provider(provider),
    }
}

/// The provider and model that the session's latest request named.
fn last_route(session: &SessionRecord) -> Option<(&str, &str)> {
    let mark = session.change.last_request.as_ref()?;
    mark.route.as_deref()?.split_once('/')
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
            trust: Default::default(),
        })
    }

    /// Serve cached answers, and accept new ones, only while `trust` permits the trust id
    /// they were read under. Without it, answers are used as they come.
    pub fn set_trust(&self, trust: Arc<dyn TrustState>) {
        let _ = self.trust.set(trust);
    }

    /// Whether facts read under `id` may be used now.
    fn trusts(&self, id: Option<&str>) -> bool {
        self.trust.get().is_none_or(|trust| trust.permits(id))
    }

    /// Whether `session` holds facts of this route from the trusted catalog.
    fn froze(&self, session: &SessionRecord, provider: &str, model: &str) -> bool {
        session
            .serving_facts_for(provider, model)
            .is_some_and(|facts| self.trusts(facts.trust_id.as_deref()))
    }

    /// The cache, emptied first when the catalog its answers came from is not the trusted
    /// one any more.
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        let mut state = self.state.lock().unwrap();
        if let (Some(trust), Some(id)) = (self.trust.get(), &state.read_under) {
            if !trust.permits(id.as_deref()) {
                state.forget();
            }
        }
        state
    }

    /// Take an answer read under `id` into account: `false` when the catalog it came from
    /// isn't the trusted one, so nothing of it may be used. An answer from another trust
    /// period than the cached ones replaces them all.
    fn read_under(&self, state: &mut State, id: Option<&str>) -> bool {
        if !self.trusts(id) {
            return false;
        }
        if state
            .read_under
            .as_ref()
            .is_some_and(|seen| seen.as_deref() != id)
        {
            state.forget();
        }
        state.read_under = Some(id.map(str::to_owned));
        true
    }

    pub async fn get(&self, arguments: Value) -> Option<CatalogGetResponse> {
        self.call("catalog.get", arguments, PAGE_BUDGET).await
    }

    pub async fn get_plane(&self, arguments: Value) -> Option<PlaneRead> {
        let body = tool_call_body("catalog.get", arguments);
        let reply = self
            .transport
            .request_with_refusal(body, PAGE_BUDGET, Some(NO_COVERAGE))
            .await;
        if matches!(&reply, Err(Error::Refused { code, .. }) if code == NO_COVERAGE) {
            // The catalog answered: it has no facts for this billing plane.
            self.outage.observe("Fusiform", true);
            return Some(PlaneRead::Uncovered);
        }
        self.catalog_answer(reply.ok())
            .map(|reply| PlaneRead::Covered(Box::new(reply)))
    }

    async fn call<T: DeserializeOwned>(
        &self,
        name: &str,
        arguments: Value,
        budget: Duration,
    ) -> Option<T> {
        let body = tool_call_body(name, arguments);
        let reply = self
            .transport
            .request_with_refusal(body, budget, Some(CATALOG_WITHDRAWN))
            .await;
        if matches!(&reply, Err(Error::Refused { code, .. }) if code == CATALOG_WITHDRAWN) {
            self.outage.observe("Fusiform", true);
            self.withdrawn().await;
            return None;
        }
        self.catalog_answer(reply.ok())
    }

    /// A read was refused because the catalog is withdrawn. The refusal reaches this
    /// client without its trust object, so ask for that; the refusal alone counts when
    /// there is no answer.
    async fn withdrawn(&self) {
        let Some(trust) = self.trust.get() else {
            return;
        };
        if self.status().await.is_none() {
            trust.refused_as_withdrawn();
        }
    }

    /// Ask for the catalog's version and trust state, and pass the trust state on.
    pub async fn status(&self) -> Option<Status> {
        let asked = Instant::now();
        let body = tool_call_body("catalog.status", json!({"polls":1}));
        let status: Option<StatusAnswer> =
            self.catalog_answer(self.transport.request(body, READ_BUDGET).await.ok());
        let status = status.map(|answer| Status {
            version: answer.status.catalog_version,
            incomplete: answer.history_loading,
            trust: answer.status.trust.map(|status| status.trust),
        });
        if let Some(trust) = self.trust.get() {
            match &status {
                Some(status) => trust.status_answered(asked, status.trust.as_ref()),
                None => trust.status_unanswered(),
            }
        }
        status
    }

    fn catalog_answer<T: DeserializeOwned>(&self, reply: Option<Vec<u8>>) -> Option<T> {
        let reply = reply.and_then(|reply| serde_json::from_slice(&reply).ok());
        self.outage.observe("Fusiform", reply.is_some());
        reply
    }

    pub(super) fn cached(&self, provider: &str, model: &str) -> Option<bool> {
        let state = self.state();
        let row = state.row(catalog_provider(provider, model), model)?;
        (row.current == Some(state.revision)).then_some(row.facts.effort_change_cache)
    }

    fn cached_facts(&self, provider: &str, model: &str) -> Option<Arc<ModelFacts>> {
        let state = self.state();
        let row = state.row(catalog_provider(provider, model), model)?;
        (row.current == Some(state.revision)).then(|| row.facts.clone())
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub(super) async fn supports(&self, provider: &str, model: &str) -> bool {
        self.model_facts(provider, model, true).await.effort()
    }

    /// Whether the catalog says that `model` takes persistent reasoning at `provider`.
    pub(super) async fn takes_persistent_reasoning(&self, provider: &str, model: &str) -> bool {
        let read = self.model_facts(provider, model, true).await;
        matches!(read, ModelRead::Answered(facts) if facts.persistent_reasoning)
    }

    fn preserved(&self, provider: &str, model: &str) -> Option<bool> {
        self.state()
            .row(catalog_provider(provider, model), model)?
            .facts
            .preserved_reasoning
    }

    #[cfg(test)]
    pub(super) fn preserved_for_test(&self, provider: &str, model: &str) -> Option<bool> {
        self.preserved(provider, model)
    }

    async fn model_facts(&self, provider: &str, model: &str, retry_if_away: bool) -> ModelRead {
        let provider = catalog_provider(provider, model);
        let reader = {
            let mut state = self.state();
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
            let state = self.state();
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
                    "fact_prefixes": &[FACT, PRESERVED_REASONING, IMAGE_COUNT, IMAGE_EDGE, REQUEST_BYTES, IMAGE_BYTES, IMAGE_FORMATS,
                        "limit.input", "limit.context", "limit.output", INPUT_MODALITIES, EFFORT_OPTIONS, EFFORT_DEFAULT, ROUTE_EFFORT_DEFAULT,
                        super::temperature::SUPPORTED, super::temperature::BOUNDS,
                        super::persistent::SUPPORTED][..],
                }), READ_BUDGET)
            .await
        else {
            let mut state = self.state();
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
        let media = MediaFacts::from_catalog(facts);
        let facts = Arc::new(ModelFacts {
            trust_id: reply.trust_id.clone(),
            effort_change_cache: fact(FACT) == Some(true),
            preserved_reasoning: fact(PRESERVED_REASONING),
            change_costs: Arc::new(ChangeFacts::from_catalog(facts, media.clone())),
            media,
            temperature: super::temperature::Range::from_catalog(facts),
            persistent_reasoning: fact(super::persistent::SUPPORTED) == Some(true),
        });
        let mut state = self.state();
        if !self.read_under(&mut state, reply.trust_id.as_deref()) {
            return ModelRead::Unanswered {
                preserved_reasoning: None,
            };
        }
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

    async fn poll(&self) -> Option<Status> {
        let status = self.status().await;
        let mut state = self.state();
        // Without current status, new runs must try a fresh read rather than reuse true.
        state.invalidate(status.as_ref().map(|status| status.version));
        status
    }

    pub fn start(self: &Arc<Self>, mut observer: Option<Box<dyn VersionObserver>>) {
        // The catalog_changed event reader will also invalidate this cache once
        // ck-bus provisions its consumer from cortexkit-bus-naming's EVENT_CONSUMERS.
        // Until then, status is the only way to learn that a cached answer changed.
        let catalog = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut wait = POLL;
            if let Some(catalog) = catalog.upgrade() {
                // A withdrawal can have happened while this module was stopped.
                let status = catalog.status().await;
                wait = next_poll(status.as_ref());
                if let Some(observer) = &mut observer {
                    observer.check(&catalog, status).await;
                }
            }
            loop {
                tokio::time::sleep(wait).await;
                let Some(catalog) = catalog.upgrade() else {
                    break;
                };
                let status = catalog.poll().await;
                wait = next_poll(status.as_ref());
                if let (Some(observer), true) = (&mut observer, status.is_some()) {
                    observer.check(&catalog, status).await;
                }
            }
        });
    }
}

fn next_poll(status: Option<&Status>) -> Duration {
    match status {
        Some(status) if !status.incomplete => POLL,
        _ => POLL_INCOMPLETE,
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

    /// The provider that the catalog and the compaction provider know a model of `provider`
    /// by: the one it serves when it is a company gateway, and otherwise `provider` itself.
    pub fn served_provider(&self, provider: &str) -> String {
        self.serves.1.served(provider)
    }

    pub(super) fn cached_preserved_reasoning(&self, provider: &str, model: &str) -> Option<bool> {
        let provider = self.served_provider(provider);
        self.effort_catalog.get()?.preserved(&provider, model)
    }

    pub(super) async fn preserved_reasoning(&self, provider: &str, model: &str) -> Option<bool> {
        let provider = self.served_provider(provider);
        self.effort_catalog
            .get()?
            .model_facts(&provider, model, false)
            .await
            .reasoning()
    }

    pub(super) fn cached_serving_facts(
        &self,
        provider: &str,
        model: &str,
    ) -> Option<Box<ServingFacts>> {
        let provider = self.served_provider(provider);
        ModelRead::Answered(self.effort_catalog.get()?.cached_facts(&provider, model)?)
            .serving(&provider, model)
    }

    pub(super) async fn admit_model_change_facts(
        &self,
        provider: &str,
        model: &str,
    ) -> Option<(bool, super::temperature::Range, Option<Box<ServingFacts>>)> {
        let provider = self.served_provider(provider);
        let catalog = self.effort_catalog.get()?;
        let read = catalog.model_facts(&provider, model, true).await;
        Some((
            read.effort(),
            read.temperature(),
            read.serving(&provider, model),
        ))
    }

    pub(super) fn cached_change_facts(
        &self,
        provider: &str,
        model: &str,
    ) -> Option<Arc<ChangeFacts>> {
        let provider = self.served_provider(provider);
        Some(
            self.effort_catalog
                .get()?
                .cached_facts(&provider, model)?
                .change_costs
                .clone(),
        )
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
        let provider = &*self.served_provider(provider);
        let run_id = run.as_ref().map(|run| run.run_id.as_str());
        if !catalog.froze(session, provider, model) {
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
            let facts = read.serving(provider, model);
            // Facts of a catalog that isn't trusted any more go, also when none replace them.
            if facts.is_some() || session.serving_facts_for(provider, model).is_some() {
                self.store.write(reference, |tx| {
                    if let Some(mut latest) = tx.session::<SessionRecord>()?.filter(|latest| {
                        latest.lineage == session.lineage && !catalog.froze(latest, provider, model)
                    }) {
                        latest.serving_facts = facts;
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
            if let Some((provider, model)) = last_route(session) {
                return session.serving_facts_for(&self.served_provider(provider), model);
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
        fallback.and_then(|(provider, model)| {
            session.serving_facts_for(&self.served_provider(provider), model)
        })
    }

    /// The facts of the model that the session's latest request went to, whichever run it was
    /// of. They need no read of the store beside `session`.
    pub(super) fn latest_serving_facts<'a>(
        &self,
        reference: &str,
        session: &'a SessionRecord,
    ) -> Option<&'a ServingFacts> {
        if session.harness == super::host::PI {
            let (provider, model) = last_route(session)?;
            return session.serving_facts_for(&self.served_provider(provider), model);
        }
        let starts = self.media_starts.0.lock().unwrap();
        let state = starts.get(reference)?;
        let (_, provider, model) = state.actual.as_ref()?;
        (state.lineage == session.lineage)
            .then(|| session.serving_facts_for(provider, model))
            .flatten()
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
        catalog.cached(&self.served_provider(&route.provider), &route.id)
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
        let period = self.run_catalog_period(session);
        let Some(run) = self
            .store
            .snapshot(session_ref, |tx| tx.run::<RunRecord>(&send.run_id))?
            .filter(|run| {
                // A run held back while the catalog was withdrawn starts in the trust period
                // that lets it start, with facts read in it.
                run.state == "pending"
                    && run.send_id == send.send_id
                    && (run.effort_change_cache.is_none() || run.catalog != period)
            })
        else {
            return Ok(true);
        };
        let route = serving_route(session, Some(&run))
            .map(|(provider, model)| (self.served_provider(provider), model));
        let model = route
            .as_ref()
            .map(|(provider, model)| (&**provider, *model));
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
            if current.effort_change_cache.is_none() || current.catalog != period {
                current.catalog = period.clone();
                current.effort_change_cache = Some(read.as_ref().is_some_and(ModelRead::effort));
                if let (Some(temperature), Some(read)) = (&mut current.temperature, &read) {
                    temperature.range = Some(read.temperature());
                }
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
                if starts_now && !catalog.froze(&latest, provider, model) {
                    let facts = read.serving(provider, model);
                    if facts.is_some() || latest.serving_facts_for(provider, model).is_some() {
                        latest.serving_facts = facts;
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
