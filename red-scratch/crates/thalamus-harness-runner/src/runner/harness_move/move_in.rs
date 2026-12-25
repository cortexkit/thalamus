//! The complete request Magic Context's `ck-mc move-in` command reads for a staged head.

use super::{transcript::MoveList, Leaving, Refusal, Runner, SessionRecord};
use crate::{management::OpenModel, neutral::setup};
use cortexkit_role_compaction::rules::{EditCost, SignedParts};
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
    /// `None` for a chat without a compaction provider. Only one that leaves sealed messages
    /// behind moves without a provider: any other move gets its first view from one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset: Option<String>,
    pub model: Model,
}

impl Setup {
    /// The setup of a move that needs a compaction provider.
    pub fn source<'a>(source: impl Into<Leaving<'a>>, model: &Model) -> Result<Self, Refusal> {
        let setup = Self::of(source.into(), model);
        if setup.preset.is_none() {
            return Err(mismatch("plan.compaction_item.preset"));
        }
        Ok(setup)
    }

    pub(super) fn of(source: Leaving<'_>, model: &Model) -> Self {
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

#[derive(Serialize)]
struct Session {
    runner: &'static str,
    harness: &'static str,
    session: String,
}

#[derive(Serialize)]
struct Rules {
    signed_parts: SignedParts,
    history_edit_cost: EditCost,
}

#[derive(Serialize)]
pub struct MoveIn {
    session: Session,
    source_harness: String,
    source_session: String,
    #[serde(flatten)]
    setup: Setup,
    #[serde(skip_serializing_if = "Option::is_none")]
    context_window: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_reserve: Option<u64>,
    rules: Rules,
    now: u64,
    #[serde(flatten)]
    list: MoveList,
}

impl MoveIn {
    pub async fn new(
        runner: &Runner,
        source: &SessionRecord,
        target: super::Target,
        route_name: String,
        setup: Setup,
        list: MoveList,
    ) -> Self {
        let super::Target {
            direction, limits, ..
        } = target;
        let preserved = runner
            .preserved_reasoning(&setup.model.provider, &setup.model.model)
            .await;
        let rules = setup::rules(&setup.model.model, preserved);
        Self {
            session: Session {
                runner: crate::runner_module(direction.target()),
                harness: direction.target(),
                session: route_name,
            },
            source_harness: source.harness.clone(),
            source_session: source.session.clone(),
            setup,
            context_window: limits.map(|(context_window, _)| context_window),
            output_reserve: limits.map(|(context_window, output_limit)| {
                super::super::compaction::output_reserve(context_window, output_limit)
            }),
            rules: Rules {
                signed_parts: rules.signed_parts,
                history_edit_cost: rules.history_edit_cost,
            },
            now: runner.now(),
            list,
        }
    }
}
