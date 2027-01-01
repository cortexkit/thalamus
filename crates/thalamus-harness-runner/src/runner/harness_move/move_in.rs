//! The model and compaction preset that a moved chat expects at its destination.

use super::{Leaving, Refusal};
use crate::management::OpenModel;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Model {
    pub provider: String,
    pub model: String,
}

impl Model {
    pub fn open(&self) -> OpenModel {
        OpenModel {
            provider: self.provider.clone(),
            id: self.model.clone(),
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Setup {
    /// `None` for a chat without a compaction provider.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset: Option<String>,
    pub model: Model,
}

impl Setup {
    pub fn of(source: Leaving<'_>, model: &Model) -> Self {
        Self {
            preset: source.preset.map(str::to_owned),
            model: model.clone(),
        }
    }

    pub fn check(
        &self,
        plan: &Map<String, Value>,
        launch: Option<&OpenModel>,
    ) -> Result<(), Refusal> {
        if plan
            .get("compaction_item")
            .and_then(|item| item["preset"].as_str())
            != self.preset.as_deref()
        {
            return Err(mismatch("plan.compaction_item.preset"));
        }
        let plan_value = Value::Object(plan.clone());
        let selected = super::super::head_selection::named(&plan_value);
        if selected
            .is_some_and(|(provider, id)| provider != self.model.provider || id != self.model.model)
        {
            return Err(mismatch("plan.model"));
        }
        if launch.is_some_and(|model| model != &self.model.open()) {
            return Err(mismatch("model"));
        }
        Ok(())
    }
}

fn mismatch(field: &str) -> Refusal {
    Refusal::new(
        "harness_move_plan_mismatch",
        &format!("{field} differs from the translated head's compaction Setup"),
        Some(json!({"field":field})),
    )
}
