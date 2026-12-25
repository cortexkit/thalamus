//! What a chat needs from the Pi host while no Pi runs for it. A chat that moves to Pi needs the
//! limits of the model it goes on with, and the certainty that nobody writes its journal any
//! more. One whose Pi has stopped needs to know which models it can change to.

use super::PiHeadHost;
use crate::{
    management::OpenModel,
    runner::{host::ModelsUnknown, pi_model},
};
use serde_json::{json, Value};
use std::sync::Mutex;

/// The models Pi last listed for this deployment, with their limits and wire APIs. `None` until
/// the catalog was read once.
#[derive(Default)]
pub(super) struct Catalog(Mutex<Option<Vec<Value>>>);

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
        *self.catalog.0.lock().unwrap() = Some(kept);
    }

    /// The route of `model` by the kept list. `None` says only that the list doesn't have it.
    pub(super) fn catalog_route(&self, model: &OpenModel) -> Option<String> {
        super::pi_model_route(self.catalog.0.lock().unwrap().as_deref()?, model)
    }

    /// The context window and output limit of `model`, `None` when Pi lists no such model or
    /// not both of them.
    pub(crate) fn catalog_limits(
        &self,
        model: &OpenModel,
    ) -> Result<Option<(u64, u64)>, ModelsUnknown> {
        let catalog = self.catalog.0.lock().unwrap();
        let rows = catalog.as_ref().ok_or(ModelsUnknown::Unavailable)?;
        Ok(
            pi_model::available(rows, &model.provider, &model.id).and_then(|row| {
                let limit = |name: &str| row[name].as_u64().filter(|limit| *limit > 0);
                limit("contextWindow").zip(limit("maxTokens"))
            }),
        )
    }
}
