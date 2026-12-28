//! What a chat needs from the Pi host while no Pi runs for it. A chat that moves to Pi needs the
//! limits of the model it goes on with, and the certainty that nobody writes its journal any
//! more. One whose Pi has stopped needs to know which models it can change to.

use super::PiHeadHost;
use crate::{
    management::OpenModel,
    pi_hosted::rpc::{ModelRoster, PiRpc},
    runner::{host::ModelsUnknown, pi_model, provider_names::fleet_provider},
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

/// Models by Pi's own provider name and model id.
pub(crate) type ModelNames = BTreeSet<(String, String)>;

#[derive(Default)]
pub(super) struct Catalog {
    /// The models Pi last listed for this deployment, with their limits and wire APIs. `None`
    /// until the catalog was read once.
    rows: Mutex<Option<Vec<Value>>>,
    /// Every model that a running Pi offered after it learned others.
    learned: watch::Sender<ModelNames>,
}

fn names(rows: &[Value]) -> impl Iterator<Item = (String, String)> + '_ {
    rows.iter().filter_map(|row| {
        let name = |field: &str| row[field].as_str().map(str::to_owned);
        name("provider").zip(name("id"))
    })
}

/// Read the models of the Pi behind `rpc` and keep them for chats in `folder`. Answers their
/// names, `None` when they couldn't be read or changed meanwhile.
pub(super) async fn read_models(
    models: &Mutex<BTreeMap<String, ModelRoster>>,
    rpc: &PiRpc,
    session: &str,
    folder: String,
) -> Option<ModelNames> {
    match rpc.model_roster().await {
        Ok(listed) => {
            let mut models = models.lock().unwrap();
            let found = listed.while_current(|rows| names(rows).collect())?;
            models.insert(folder, listed);
            Some(found)
        }
        Err(error) => {
            tracing::warn!(target: "pi_head", %session, %error, "the attached Pi head's models could not be read");
            None
        }
    }
}

impl PiHeadHost {
    /// Keep what a chat without a Pi needs of the models in Pi's own list `rows`.
    pub(crate) fn note_catalog(&self, rows: &[Value]) {
        let kept = rows
            .iter()
            .map(|row| {
                json!({"provider": row["provider"], "id": row["id"], "api": row["api"],
                    "contextWindow": row["contextWindow"], "maxTokens": row["maxTokens"]})
            })
            .collect();
        *self.catalog.rows.lock().unwrap() = Some(kept);
    }

    /// Read the models of a Pi again each time it learned others, so that the chats in its
    /// folder and the catalog's reader know them too.
    pub(super) fn follow_models(self: &Arc<Self>, rpc: &Arc<PiRpc>, session: &str, folder: &str) {
        let (host, pipe) = (Arc::downgrade(self), Arc::downgrade(rpc));
        let (session, folder) = (session.to_owned(), folder.to_owned());
        rpc.on_learned(Arc::new(move || {
            let (Some(host), Some(pipe)) = (host.upgrade(), pipe.upgrade()) else {
                return;
            };
            let (session, folder) = (session.clone(), folder.clone());
            tokio::spawn(async move {
                if let Some(found) = read_models(&host.models, &pipe, &session, folder).await {
                    host.catalog.learned.send_if_modified(|learned| {
                        let before = learned.len();
                        learned.extend(found);
                        learned.len() != before
                    });
                }
            });
        }));
    }

    /// Every model that a running Pi offered after it learned others.
    pub(crate) fn learned_models(&self) -> watch::Receiver<ModelNames> {
        self.catalog.learned.subscribe()
    }

    /// Whether a running Pi offered `model` after it learned others.
    pub(super) fn has_learned(&self, model: &OpenModel) -> bool {
        let same = |provider: &str| fleet_provider(provider) == fleet_provider(&model.provider);
        let learned = self.catalog.learned.borrow();
        learned.iter().any(|(p, id)| *id == model.id && same(p))
    }

    /// Whether the kept list has all of `wanted`.
    pub(crate) fn catalog_has<'a>(
        &self,
        mut wanted: impl Iterator<Item = &'a (String, String)>,
    ) -> bool {
        let listed = self.catalog.rows.lock().unwrap();
        let listed: ModelNames = listed.as_deref().map(names).into_iter().flatten().collect();
        wanted.all(|model| listed.contains(model))
    }

    /// The route of `model` by the kept list. `None` says only that the list doesn't have it.
    pub(super) fn catalog_route(&self, model: &OpenModel) -> Option<String> {
        super::pi_model_route(self.catalog.rows.lock().unwrap().as_deref()?, model)
    }

    /// Whether the Pi behind `rpc`, which has just refused `model`, will refuse it every time:
    /// it lists its models without that one, and so does the list kept of an earlier Pi. A Pi
    /// that lists none at all, or is learning others, may still get it.
    pub(super) async fn surely_lacks(&self, rpc: &PiRpc, model: &OpenModel) -> bool {
        let lacks = |rows: &[Value]| {
            !rows.is_empty() && pi_model::available(rows, &model.provider, &model.id).is_none()
        };
        let listed = rpc.model_roster().await.ok();
        listed.is_some_and(|roster| roster.while_current(lacks) == Some(true))
            && self.catalog_route(model).is_none()
    }

    /// The context window and output limit of `model`, `None` when Pi lists no such model or
    /// not both of them.
    pub(crate) fn catalog_limits(
        &self,
        model: &OpenModel,
    ) -> Result<Option<(u64, u64)>, ModelsUnknown> {
        let catalog = self.catalog.rows.lock().unwrap();
        let rows = catalog.as_ref().ok_or(ModelsUnknown::Unavailable)?;
        Ok(
            pi_model::available(rows, &model.provider, &model.id).and_then(|row| {
                let limit = |name: &str| row[name].as_u64().filter(|limit| *limit > 0);
                limit("contextWindow").zip(limit("maxTokens"))
            }),
        )
    }
}
