//! Cache the Fusiform model catalog's effort and reasoning facts together.

use super::{Refusal, RunRecord, Runner, SendRecord, SendState, SessionRecord};
use crate::compaction::client::Transport;
use cortexkit_role_compaction::media::{MediaCount, MediaKind, MediaLimits, MediaLongEdge};
use fusiform_protocol::{CatalogGetResponse, StatusResponse};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const FACT: &str = "capability.effort_change_cache";
const PRESERVED_REASONING: &str = "capability.preserved_reasoning";
const IMAGE_COUNT: &str = "limit.images_per_request";
const COUNTED_KINDS: &str = "limit.images_per_request.counted_kinds";
const IMAGE_EDGE: &str = "limit.image_long_edge_px";
const IMAGE_EDGE_ABOVE: &str = "limit.image_long_edge_px.above_images.";
const REQUEST_BYTES: &str = "limit.request_bytes";
const IMAGE_BYTES: &str = "limit.image_bytes";
const IMAGE_FORMATS: &str = "capability.image_formats";
pub(crate) const MODULE: &str = "fusiform";
const POLL: Duration = Duration::from_secs(15 * 60);
const READ_BUDGET: Duration = Duration::from_secs(2);
const RETRY: Duration = Duration::from_secs(15);

pub(crate) struct Catalog {
    transport: Arc<dyn Transport>,
    state: Mutex<State>,
}

#[derive(Clone, Default)]
struct ModelFacts {
    effort_change_cache: bool,
    preserved_reasoning: Option<bool>,
    media: MediaFacts,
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

    fn reusable(&self, row: &ModelRow, retry_if_away: bool) -> Option<ModelFacts> {
        if row.current == Some(self.revision) {
            Some(row.facts.clone())
        } else if !retry_if_away
            && row
                .retry
                .is_some_and(|(revision, at)| revision == self.revision && Instant::now() < at)
        {
            // An outage must not delay every step. The serving rules can use the last
            // successful value; an effort change still assumes a cache miss.
            Some(ModelFacts {
                effort_change_cache: false,
                ..row.facts.clone()
            })
        } else {
            None
        }
    }

    fn clear(&mut self) {
        self.revision = self.revision.wrapping_add(1);
    }

    fn invalidate(&mut self, version: Option<i64>) {
        if version.is_none_or(|next| self.version.is_none_or(|seen| next > seen)) {
            self.clear();
            self.version = version;
        }
    }
}

fn catalog_provider<'a>(provider: &'a str, model: &str) -> &'a str {
    // Antigravity's own catalog aliases are under google, never the canonical model
    // from another route. A wire-only model name with no alias row stays unsupported.
    if provider == "google-antigravity" && model.starts_with("antigravity-") {
        "google"
    } else {
        provider
    }
}

impl Catalog {
    pub(crate) fn new(transport: Arc<dyn Transport>) -> Arc<Self> {
        Arc::new(Self {
            transport,
            state: Mutex::new(State::default()),
        })
    }

    async fn call<T: DeserializeOwned>(&self, name: &str, arguments: Value) -> Option<T> {
        let body = json!({"name": name, "arguments": arguments})
            .to_string()
            .into_bytes();
        let reply = self.transport.request(body, READ_BUDGET).await.ok()?;
        serde_json::from_slice(&reply).ok()
    }

    pub(super) fn cached(&self, provider: &str, model: &str) -> Option<bool> {
        let state = self.state.lock().unwrap();
        let row = state.row(catalog_provider(provider, model), model)?;
        (row.current == Some(state.revision)).then_some(row.facts.effort_change_cache)
    }

    pub(super) async fn supports(&self, provider: &str, model: &str) -> bool {
        // A new run retries an unavailable effort read at once. Only repeated reads
        // during a run's steps wait out the outage backoff.
        self.model_facts(provider, model, true)
            .await
            .effort_change_cache
    }

    fn preserved(&self, provider: &str, model: &str) -> Option<bool> {
        self.state
            .lock()
            .unwrap()
            .row(catalog_provider(provider, model), model)?
            .facts
            .preserved_reasoning
    }

    async fn model_facts(&self, provider: &str, model: &str, retry_if_away: bool) -> ModelFacts {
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
                    "fact_prefixes": if super::media_limits::ENABLED {
                        &[FACT, PRESERVED_REASONING, IMAGE_COUNT, IMAGE_EDGE, REQUEST_BYTES, IMAGE_BYTES, IMAGE_FORMATS][..]
                    } else {
                        &[FACT, PRESERVED_REASONING][..]
                    },
                }),
            )
            .await
        else {
            let mut state = self.state.lock().unwrap();
            let row = state.row_mut(provider, model);
            row.retry = Some((revision, Instant::now() + RETRY));
            return ModelFacts { effort_change_cache: false, ..row.facts.clone() };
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
            media: if super::media_limits::ENABLED {
                MediaFacts::from_catalog(facts)
            } else {
                MediaFacts::default()
            },
        };
        let mut state = self.state.lock().unwrap();
        // A poll or event can invalidate an in-flight read. Never give a run a true
        // answer from before the latest known catalog version.
        if state
            .version
            .is_some_and(|seen| reply.catalog_version < seen)
            || (state.revision != revision && state.version != Some(reply.catalog_version))
        {
            return ModelFacts {
                effort_change_cache: false,
                ..state
                    .row(provider, model)
                    .map(|row| row.facts.clone())
                    .unwrap_or_default()
            };
        }
        state.invalidate(Some(reply.catalog_version));
        let current = state.revision;
        let row = state.row_mut(provider, model);
        row.current = Some(current);
        row.facts = facts.clone();
        row.retry = None;
        facts
    }

    async fn poll(&self) {
        let status = self
            .call::<StatusResponse>("catalog.status", json!({"polls":1}))
            .await;
        let mut state = self.state.lock().unwrap();
        // Without current status, new runs must try a fresh read rather than reuse true.
        state.invalidate(status.map(|status| status.catalog_version));
    }

    pub(crate) fn start(self: &Arc<Self>) {
        // The catalog_changed event reader will also invalidate this cache once
        // ck-bus provisions its consumer from cortexkit-bus-naming's EVENT_CONSUMERS.
        // Until then, status is the only way to learn that a cached answer changed.
        let catalog = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(POLL).await;
                let Some(catalog) = catalog.upgrade() else {
                    break;
                };
                catalog.poll().await;
            }
        });
    }
}

impl Runner {
    pub(crate) fn set_effort_catalog(&self, catalog: Arc<Catalog>) {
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
            .preserved_reasoning
    }

    pub(super) async fn serving_facts(
        &self,
        provider: &str,
        model: &str,
    ) -> Option<Box<ServingFacts>> {
        if !super::media_limits::ENABLED {
            return None;
        }
        let facts = self
            .effort_catalog
            .get()?
            .model_facts(provider, model, false)
            .await;
        Some(Box::new(ServingFacts {
            provider: provider.to_owned(),
            model: model.to_owned(),
            preserved_reasoning: facts.preserved_reasoning,
            media: facts.media,
        }))
    }

    pub(super) async fn frozen_serving_facts(
        &self,
        reference: &str,
        session: &SessionRecord,
        provider: &str,
        model: &str,
    ) -> Result<Option<Box<ServingFacts>>, Refusal> {
        let matches = |facts: &&ServingFacts| facts.provider == provider && facts.model == model;
        if let Some(facts) = session.serving_facts.as_deref().filter(matches) {
            return Ok(Some(Box::new(facts.clone())));
        }
        let mut current = self.session(reference)?;
        if let Some(facts) = current
            .as_ref()
            .and_then(|current| current.serving_facts.as_deref().filter(matches))
        {
            return Ok(Some(Box::new(facts.clone())));
        }
        let facts = self.serving_facts(provider, model).await;
        if let (Some(facts), Some(before)) = (&facts, current.take()) {
            self.store.write(reference, |tx| {
                if let Some(mut latest) = tx.session::<SessionRecord>()?.filter(|latest| {
                    latest.lineage == session.lineage
                        && latest.serving_facts == before.serving_facts
                }) {
                    latest.serving_facts = Some(facts.clone());
                    tx.put_session(&latest, self.now())?;
                }
                Ok(())
            })?;
        }
        Ok(facts)
    }

    /// Whether the run `session_ref`'s next request belongs to froze
    /// `capability.effort_change_cache` as true when it started. A host whose own
    /// request path must hold the request-level effort steady for the cache (Claude
    /// Code's gateway) reads it per request. False with no live run, no fact, or a store
    /// that can't be read: the request then goes out as the host wrote it.
    pub(crate) fn run_keeps_cache_on_effort(&self, session_ref: &str) -> bool {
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
        let model = run
            .model
            .as_ref()
            .map(|model| (model.provider.as_str(), model.model.as_str()))
            .or_else(|| {
                session
                    .host_model
                    .as_ref()
                    .or(session.launch.model.as_ref())
                    .map(|model| (model.provider.as_str(), model.id.as_str()))
            });
        let fact = match model {
            Some((provider, model)) => match catalog.cached(provider, model) {
                Some(fact) => fact,
                None => {
                    self.session_io_host(session_ref, guard, catalog.supports(provider, model))
                        .await?
                }
            },
            None => false,
        };
        // A cache miss releases the session lock. Do not authorize a handoff from
        // a send retracted or replaced while Fusiform was answering.
        Ok(self.store.write(session_ref, |tx| {
            if !tx.send::<SendRecord>(&send.send_id)?.is_some_and(|stored| {
                stored.state == SendState::Accepted
                    && stored.delivery_id == send.delivery_id
                    && stored.delivered.is_none()
            }) {
                return Ok(false);
            }
            let Some(mut current) = tx
                .run::<RunRecord>(&run.run_id)?
                .filter(|current| current.state == "pending" && current.lineage == run.lineage)
            else {
                return Ok(false);
            };
            if current.effort_change_cache.is_none() {
                current.effort_change_cache = Some(fact);
                tx.put_run(&current.run_id, &current)?;
            }
            Ok(true)
        })?)
    }
}

#[cfg(test)]
pub(super) mod tests;
