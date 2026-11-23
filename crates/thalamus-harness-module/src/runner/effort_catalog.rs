//! Cache the Fusiform model catalog's effort fact between runs, not during a live run.

use super::{Refusal, RunRecord, Runner, SendRecord, SendState, SessionRecord};
use crate::compaction::client::Transport;
use fusiform_protocol::{CatalogGetResponse, StatusResponse};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

const FACT: &str = "capability.effort_change_cache";
pub(crate) const MODULE: &str = "fusiform";
const POLL: Duration = Duration::from_secs(15 * 60);
const READ_BUDGET: Duration = Duration::from_secs(2);

pub(crate) struct Catalog {
    transport: Arc<dyn Transport>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    version: Option<i64>,
    revision: u64,
    facts: HashMap<String, HashMap<String, bool>>,
}

impl State {
    fn cached(&self, provider: &str, model: &str) -> Option<bool> {
        self.facts.get(provider)?.get(model).copied()
    }

    fn clear(&mut self) {
        self.revision = self.revision.wrapping_add(1);
        self.facts.clear();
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
        let reply = tokio::time::timeout(READ_BUDGET, self.transport.request(body, READ_BUDGET))
            .await
            .ok()?
            .ok()?;
        serde_json::from_slice(&reply).ok()
    }

    pub(super) fn cached(&self, provider: &str, model: &str) -> Option<bool> {
        self.state
            .lock()
            .unwrap()
            .cached(catalog_provider(provider, model), model)
    }

    pub(super) async fn supports(&self, provider: &str, model: &str) -> bool {
        let provider = catalog_provider(provider, model);
        let revision = {
            let state = self.state.lock().unwrap();
            if let Some(fact) = state.cached(provider, model) {
                return fact;
            }
            state.revision
        };
        // CatalogGetRequest is deserialize-only; the response type checks the full wire
        // shape before a fact from it can authorize keeping the cached prefix.
        let Some(reply) = self
            .call::<CatalogGetResponse>(
                "catalog.get",
                json!({
                    "provider_id": provider, "model_id": model, "fact_prefixes": [FACT],
                }),
            )
            .await
        else {
            return false;
        };
        let fact = reply
            .models
            .get(&format!("{provider}/{model}"))
            .and_then(|facts| facts.get(FACT))
            .and_then(Value::as_bool)
            == Some(true);
        let mut state = self.state.lock().unwrap();
        // A poll or event can invalidate an in-flight read. Never give a run a true
        // answer from before the latest known catalog version.
        if state
            .version
            .is_some_and(|seen| reply.catalog_version < seen)
        {
            return false;
        }
        if state.revision != revision && state.version != Some(reply.catalog_version) {
            return false;
        }
        state.invalidate(Some(reply.catalog_version));
        state
            .facts
            .entry(provider.to_owned())
            .or_default()
            .insert(model.to_owned(), fact);
        fact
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
