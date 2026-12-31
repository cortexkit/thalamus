//! A personal chat composes its plan from catalogs under its own scope.
use super::SYSTEM_JOIN;
use crate::{
    management::SessionScope,
    native_tools::{self, OpenSessionError, Provider, SessionBind},
};
use cortexkit_role_llm_runner::baseline::{AbsentItem, Baseline, BaselineItem};
use cortexkit_role_tool_provider::catalog::{
    composition_digest, CatalogAnswer, CatalogRequest, CatalogTool, SystemTextItem,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// The app waits ten seconds for its chat to open, and then its request goes out without
/// CortexKit. A part that isn't ready by now is left out instead, and asked again at the chat's
/// next opening.
const CATALOG_WAIT: std::time::Duration = std::time::Duration::from_secs(4);

#[derive(Clone, Deserialize, PartialEq, Serialize)]
pub(in crate::runner) struct Catalog {
    tools: Vec<Value>,
    digest: String,
    guidance: Option<String>,
    text_digest: Option<String>,
    preflight_digest: Option<String>,
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub(in crate::runner) struct Snapshot {
    answered: BTreeMap<String, Catalog>,
    absent: BTreeMap<String, String>,
}

impl Snapshot {
    pub(in crate::runner) fn complete(&self) -> bool {
        self.absent.is_empty()
    }

    pub(in crate::runner) fn left_out(&self) -> Vec<&str> {
        self.absent
            .iter()
            .filter(|(_, reason)| reason.as_str() == "unavailable")
            .map(|(provider, _)| provider.as_str())
            .collect()
    }

    pub(in crate::runner) fn answered(&self, provider: &str) -> bool {
        self.answered.contains_key(provider)
    }

    /// A retry only adds answers. A catalog that momentarily omits a provider must
    /// not drop that provider's already frozen tools, guidance or hooks.
    pub(in crate::runner) fn keep_admitted(&self, plan: &mut Value, previous: Option<&Value>) {
        let offered: BTreeSet<String> = plan["tool_items"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|item| item["provider"].as_str().map(str::to_owned))
            .collect();
        let keep = |item: &Value| {
            item["provider"]
                .as_str()
                .is_some_and(|id| self.answered(id))
        };
        let copy = |item: &Value| {
            keep(item)
                && item["provider"]
                    .as_str()
                    .is_some_and(|id| !offered.contains(id))
        };
        for field in ["tool_items", "system_text_items", "step_transform_items"] {
            let mut selected: Vec<_> = plan[field]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|item| keep(item))
                .cloned()
                .collect();
            if let Some(previous) = previous {
                selected.extend(
                    previous[field]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|item| copy(item))
                        .cloned(),
                );
            }
            plan[field] = json!(selected);
        }
        if !keep(&plan["compaction_item"]) {
            let previous = previous
                .and_then(|plan| plan.get("compaction_item"))
                .filter(|item| copy(item));
            if let Some(item) = previous {
                plan["compaction_item"] = item.clone();
            } else {
                plan.as_object_mut()
                    .expect("a personal plan is an object")
                    .remove("compaction_item");
            }
        }
    }

    /// Ask the parts for their tools and texts, and say whether anything changed. With `known`
    /// only those that never answered are asked. A part that doesn't answer keeps the answer that
    /// the chat has from it.
    pub(in crate::runner) async fn fill(
        &mut self,
        plan: &Value,
        expected: &[String],
        provider: &Arc<dyn Provider>,
        bind: &SessionBind,
        scope: &SessionScope,
        known: bool,
    ) -> bool {
        let empty = Vec::new();
        let tools = plan["tool_items"].as_array().unwrap_or(&empty);
        let texts = plan["system_text_items"].as_array().unwrap_or(&empty);
        let pending: Vec<_> = expected
            .iter()
            .filter(|id| !known || !self.answered.contains_key(*id))
            .collect();
        let deadline = tokio::time::Instant::now() + CATALOG_WAIT;
        let outcomes = futures_util::future::join_all(pending.into_iter().map(|id| async move {
            let Some(tool) = tools.iter().find(|item| item["provider"] == id.as_str()) else {
                return (id, Err("not_installed"));
            };
            let mut request = CatalogRequest::new(params(tool));
            if let Some(preset) = tool["preset"].as_str() {
                request = request.with_preset(preset);
            }
            if let Some(text) = texts.iter().find(|item| item["provider"] == id.as_str()) {
                request = request.with_system_text(SystemTextItem {
                    preset: text["preset"].as_str().map(str::to_owned),
                    params: params(text),
                });
            }
            let answer = tokio::time::timeout_at(
                deadline,
                native_tools::fetch_catalog_inner(
                    provider,
                    id,
                    bind.for_provider(id),
                    scope,
                    request,
                    true,
                ),
            )
            .await;
            (
                id,
                match answer {
                    Ok(Ok(answer)) => decode(id, answer).ok_or("invalid_catalog"),
                    Err(_) | Ok(Err(OpenSessionError::NativeCatalogUnavailable { .. })) => {
                        Err("unavailable")
                    }
                    Ok(Err(_)) => Err("refused"),
                },
            )
        }))
        .await;
        let mut changed = false;
        for (id, outcome) in outcomes {
            match outcome {
                Ok(answer) => {
                    self.absent.remove(id);
                    changed |= self.answered.get(id) != Some(&answer);
                    self.answered.insert(id.clone(), answer);
                }
                Err(_) if self.answered.contains_key(id) => {}
                Err(reason) => {
                    self.absent.insert(id.clone(), reason.into());
                }
            }
        }
        changed
    }

    pub(in crate::runner) fn freeze(&self, plan: &mut Value, order: &[String]) -> Frozen {
        let mut seen = BTreeSet::new();
        let mut definitions = Vec::new();
        let mut tools = Vec::new();
        let mut texts = Vec::new();
        let mut items = Vec::new();
        let mut providers = Vec::new();
        let mut selections = Vec::new();
        for id in order {
            let Some(answer) = self.answered.get(id) else {
                continue;
            };
            let mut named = Vec::new();
            let mut names = Vec::new();
            for tool in &answer.tools {
                let Some(name) = tool["name"].as_str() else {
                    continue;
                };
                if !seen.insert(name) {
                    tracing::warn!(target: "personal", provider = id, "a duplicate personal tool was left out");
                    continue;
                }
                let capabilities: BTreeSet<_> = tool["capabilities"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .collect();
                named.push(json!({"name":name, "capabilities":capabilities}));
                names.push(name.to_owned());
                definitions.push(tool.clone());
            }
            named.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
            providers.push(json!({"provider":id,"tools":named}));
            let tool_item = plan["tool_items"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|item| item["provider"] == id.as_str());
            if let Some(tool) = tool_item {
                selections.push(native_tools::Selection {
                    module_id: id.clone(),
                    preset: tool["preset"].as_str().map(str::to_owned),
                    params: Some(params(tool)),
                    allow: native_tools::Allow::Names(names.clone()),
                });
            }
            tools.push((id.clone(), names));
            items.push(BaselineItem::new(id, &answer.digest).with_item("tools"));
            if plan["system_text_items"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|item| item["provider"] == id.as_str())
            {
                if let Some(body) = answer.guidance.as_ref().filter(|text| !text.is_empty()) {
                    texts.push(body.as_str());
                }
                if let (Some(digest), Some(preflight)) =
                    (&answer.text_digest, &answer.preflight_digest)
                {
                    items.push(
                        BaselineItem::new(id, digest)
                            .with_item("system_text")
                            .with_preflight_digest(preflight),
                    );
                }
            }
        }
        providers.sort_by(|a, b| a["provider"].as_str().cmp(&b["provider"].as_str()));
        plan["composition"] = json!({"providers":providers});
        let digest = composition_digest(&plan["composition"]).expect("provider catalog is JSON");
        plan["composition_digest"] = json!(digest);
        let absent = self
            .absent
            .iter()
            .map(|(id, reason)| AbsentItem {
                provider: id.clone(),
                kind: "tools".into(),
                reason: reason.clone(),
                provider_code: None,
            })
            .collect();
        let baseline = Baseline::new(
            items,
            &digest,
            tools.iter().flat_map(|(_, names)| names.clone()).collect(),
        )
        .with_absent_items(absent);
        Frozen {
            baseline,
            tools,
            definitions,
            selections,
            guidance: (!texts.is_empty()).then(|| texts.join(SYSTEM_JOIN)),
        }
    }
}

fn params(item: &Value) -> Map<String, Value> {
    item["params"].as_object().cloned().unwrap_or_default()
}

fn decode(module: &str, mut answer: Value) -> Option<Catalog> {
    let rows = answer
        .as_object_mut()?
        .entry("tools")
        .or_insert_with(|| json!([]))
        .as_array_mut()?;
    rows.retain(
        |row| match serde_json::from_value::<CatalogTool>(row.clone()) {
            Ok(tool) => {
                !matches!(tool.name.as_str(), "" | "invalid" | "user_command.invoke")
                    && tool.input_schema["type"] == "object"
                    && tool
                        .input_schema
                        .get("properties")
                        .is_none_or(Value::is_object)
                    && tool.description.is_some()
                    && cortexkit_role_tool_provider::catalog::check_reply(&tool).is_ok()
                    && tool.schema_pin().encode().is_ok()
            }
            _ => false,
        },
    );
    for row in rows.iter_mut() {
        if let Some(row) = row.as_object_mut() {
            row.remove("remote");
        }
    }
    let tools = rows.clone();
    let catalog: CatalogAnswer = serde_json::from_value(answer).ok()?;
    let text = catalog.system_text;
    tracing::debug!(target: "personal", provider = module, tool_count = tools.len(), "a personal catalog was read");
    Some(Catalog {
        tools,
        digest: catalog.catalog_digest,
        guidance: text.as_ref().and_then(|text| text.text.clone()),
        text_digest: text.as_ref().map(|text| text.item_digest.clone()),
        preflight_digest: text.map(|text| text.preflight_digest),
    })
}

pub(in crate::runner) struct Frozen {
    pub(in crate::runner) baseline: Baseline,
    pub(in crate::runner) tools: Vec<(String, Vec<String>)>,
    pub(in crate::runner) definitions: Vec<Value>,
    pub(in crate::runner) selections: Vec<native_tools::Selection>,
    pub(in crate::runner) guidance: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn personal_plan_only_reasks_left_out_providers_and_reports_silence_not_absence() {
        use crate::native_tools::tests::{scope, FakeAft};
        let fake = FakeAft::new(1_000);
        let provider: Arc<dyn Provider> = fake.clone();
        let order = ["aft".into(), "magic-context".into()];
        let bind = SessionBind::new("opencode2", "own-shop-chat");
        let scope = scope();
        let aft = json!({"provider":"aft","preset":"head"});
        let memory = json!({"provider":"magic-context","preset":"head"});
        let mut snapshot = Snapshot::default();
        assert!(
            snapshot
                .fill(
                    &json!({"tool_items":[aft]}),
                    &order,
                    &provider,
                    &bind,
                    &scope,
                    true,
                )
                .await
        );
        assert!(!snapshot.complete());
        assert!(snapshot.left_out().is_empty());
        fake.open_errors.lock().unwrap().insert(
            "magic-context".into(),
            [Some(crate::native_tools::Outcome::DeadlineExceeded)].into(),
        );
        let installed = json!({"tool_items":[aft,memory]});
        assert!(
            !snapshot
                .fill(&installed, &order, &provider, &bind, &scope, true)
                .await
        );
        assert_eq!(snapshot.left_out(), ["magic-context"]);
        assert!(
            snapshot
                .fill(&installed, &order, &provider, &bind, &scope, true)
                .await
        );
        assert!(snapshot.complete());
        assert!(snapshot.left_out().is_empty());
        let targets = fake.targets.lock().unwrap();
        assert_eq!(
            targets.as_slice(),
            ["aft", "magic-context", "magic-context"]
        );
    }

    #[tokio::test]
    async fn personal_plan_takes_what_a_part_changed_and_keeps_the_rest_when_it_is_renewed() {
        use crate::native_tools::tests::{catalog, scope, FakeAft};
        let fake = FakeAft::new(1_000);
        let provider: Arc<dyn Provider> = fake.clone();
        let order = ["aft".into(), "magic-context".into()];
        let bind = SessionBind::new("opencode2", "own-shop-chat");
        let scope = scope();
        let installed = json!({"tool_items":[{"provider":"aft","preset":"head"},
            {"provider":"magic-context","preset":"head"}]});
        let mut snapshot = Snapshot::default();
        let ask = |known: bool, mut snapshot: Snapshot| {
            let (installed, order, provider, bind, scope) =
                (&installed, &order, &provider, &bind, &scope);
            async move {
                let changed = snapshot
                    .fill(installed, order, provider, bind, scope, known)
                    .await;
                (changed, snapshot)
            }
        };
        let changed;
        (changed, snapshot) = ask(false, snapshot).await;
        assert!(changed && snapshot.complete());
        let changed;
        (changed, snapshot) = ask(false, snapshot).await;
        assert!(!changed, "the same answers change nothing");

        // Magic Context was switched off in this project, and Code Tools doesn't answer.
        let mut off = catalog(1_000);
        off["tools"] = json!([]);
        fake.catalogs
            .lock()
            .unwrap()
            .insert("magic-context".into(), off);
        fake.open_errors.lock().unwrap().insert(
            "aft".into(),
            [Some(crate::native_tools::Outcome::DeadlineExceeded)].into(),
        );
        let changed;
        (changed, snapshot) = ask(true, snapshot).await;
        assert!(!changed, "nobody was asked");
        let changed;
        (changed, snapshot) = ask(false, snapshot).await;
        assert!(changed && snapshot.complete());
        assert!(snapshot.answered["magic-context"].tools.is_empty());
        assert!(!snapshot.answered["aft"].tools.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn personal_plan_leaves_out_a_part_that_stays_silent_before_the_app_gives_up() {
        struct Silent;
        #[async_trait::async_trait]
        impl Provider for Silent {
            async fn modules(&self) -> Result<Vec<String>, native_tools::Outcome> {
                Ok(vec!["aft".into()])
            }
            async fn open(
                &self,
                _module: &str,
                _bind: Option<&subc_protocol::BindIdentity>,
                _scope: Option<&SessionScope>,
            ) -> Result<native_tools::OpenedRoute, native_tools::Outcome> {
                std::future::pending().await
            }
        }
        let provider: Arc<dyn Provider> = Arc::new(Silent);
        let mut snapshot = Snapshot::default();
        let began = tokio::time::Instant::now();
        assert!(
            !snapshot
                .fill(
                    &json!({"tool_items":[{"provider":"aft","preset":"head"}]}),
                    &["aft".into()],
                    &provider,
                    &SessionBind::new("opencode2", "own-shop-chat"),
                    &crate::native_tools::tests::scope(),
                    true,
                )
                .await
        );
        assert_eq!(snapshot.left_out(), ["aft"]);
        assert!(began.elapsed() < std::time::Duration::from_secs(5));
    }

    #[test]
    fn personal_plan_keeps_first_offered_tool_and_drops_bad_tools_not_the_provider() {
        use crate::native_tools::tests::catalog;
        let mut aft = catalog(1_000);
        aft["tools"].as_array_mut().unwrap().truncate(1);
        let mut memory = aft.clone();
        let mut good = aft["tools"][0].clone();
        good["name"] = json!("remember");
        let mut bad_schema = good.clone();
        bad_schema["name"] = json!("schema_union");
        bad_schema["input_schema"] = json!({"oneOf":[{"type":"object"}]});
        memory["tools"] = json!([memory["tools"][0], good, bad_schema]);
        let mut snapshot = Snapshot {
            answered: BTreeMap::from([
                ("aft".into(), decode("aft", aft).unwrap()),
                (
                    "magic-context".into(),
                    decode("magic-context", memory).unwrap(),
                ),
            ]),
            ..Default::default()
        };
        snapshot.answered.get_mut("aft").unwrap().guidance = Some("Code guidance.".into());
        snapshot.answered.get_mut("magic-context").unwrap().guidance =
            Some("Context guidance.".into());
        let table = json!([{"provider":"aft","preset":"head"},{"provider":"magic-context","preset":"head"}]);
        let mut plan = json!({"tool_items":table, "system_text_items":table});
        let answer = snapshot.freeze(&mut plan, &["aft".into(), "magic-context".into()]);
        assert_eq!(
            answer.tools,
            [
                ("aft".to_owned(), vec!["read".to_owned()]),
                ("magic-context".to_owned(), vec!["remember".to_owned()])
            ]
        );
        assert_eq!(
            answer.guidance.as_deref(),
            Some("Code guidance.\n\nContext guidance.")
        );
        assert!(answer.baseline.absent_items.is_empty());
    }
}
