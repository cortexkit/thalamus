//! What a chat that moves to Pi needs from the Pi host before a Pi runs for it: the limits of
//! the model it goes on with, and the certainty that nobody writes its journal any more.

use super::PiHeadHost;
use crate::{
    management::OpenModel,
    runner::{host::ModelsUnknown, pi_model},
};
use serde_json::{json, Value};
use std::sync::Mutex;

/// The models Pi last listed for this deployment, with their limits. `None` until the catalog
/// was read once.
#[derive(Default)]
pub(super) struct Catalog(Mutex<Option<Vec<Value>>>);

impl PiHeadHost {
    /// Keep the limits of the models in Pi's own list `rows`.
    pub(crate) fn note_catalog(&self, rows: &[Value]) {
        let limits = rows
            .iter()
            .map(|row| {
                json!({"provider": row["provider"], "id": row["id"],
                    "contextWindow": row["contextWindow"], "maxTokens": row["maxTokens"]})
            })
            .collect();
        *self.catalog.0.lock().unwrap() = Some(limits);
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
