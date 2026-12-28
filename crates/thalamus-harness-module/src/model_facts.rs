//! Project the catalog's served facts into the files used by hosted plugins and OpenCode.

use fusiform_protocol::CatalogGetResponse;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

mod cache;
mod command;
pub(crate) mod held;
mod refresh;
pub(crate) mod server;
pub(crate) use cache::{cached, folder, prepare, Paths, MARKER, MODELS_PATH};
pub use command::{run, SUBCOMMAND};
pub(crate) use refresh::{Refresh, Source};

#[cfg(test)]
mod tests;
#[cfg(all(test, target_os = "linux"))]
pub(crate) use tests::assert_process_paths;
#[cfg(test)]
pub(crate) use tests::{
    publish_opus, publish_test_version, publish_trusted_models, publish_trusted_version,
};

// These two served keys are newer than the pinned protocol's SERVED_FACTS list.
const INPUT_LIMIT: &str = "limit.input";
const PERSISTENT_REASONING: &str = "capability.persistent_reasoning";
const REASONING_OPTIONS: &str = "capability.reasoning_options";
/// An alias route's own default effort, a bare string. Hand-kept alias rows carry it;
/// vendor rows carry only the vendor's documented default.
pub(super) const ROUTE_REASONING_DEFAULT: &str = "route.reasoning_default";

struct Fact {
    catalog: &'static str,
    plugin: Option<&'static str>,
    opencode: Option<&'static str>,
    projection: Projection,
}

enum Projection {
    CopyIf(fn(&Value) -> bool),
    EffortOptions,
    EffortDefault,
}

impl Fact {
    fn value<'a>(&self, row: &'a Row) -> Option<&'a Value> {
        if let Projection::EffortDefault = self.projection {
            effort_options(row.get(REASONING_OPTIONS)?)?;
            // The route's own default wins over the vendor's API default.
            if let Some(route) = row.get(ROUTE_REASONING_DEFAULT).filter(|v| v.is_string()) {
                return Some(route);
            }
            let value = row.get(self.catalog)?;
            if value.get("type")?.as_str()? != "effort" {
                return None;
            }
            return value.get("value").filter(|value| value.is_string());
        }
        let value = row.get(self.catalog)?;
        match self.projection {
            Projection::CopyIf(valid) => valid(value).then_some(value),
            Projection::EffortOptions => effort_options(value),
            Projection::EffortDefault => unreachable!("handled above"),
        }
    }
}

fn effort_options(value: &Value) -> Option<&Value> {
    value
        .as_array()?
        .iter()
        .filter(|option| option.get("type").and_then(Value::as_str) == Some("effort"))
        .find_map(|option| {
            let values = option.get("values")?;
            values
                .as_array()?
                .iter()
                .all(Value::is_string)
                .then_some(values)
        })
}

const FACTS: &[Fact] = &[
    Fact {
        catalog: "model.name",
        plugin: Some("name"),
        opencode: Some("name"),
        projection: Projection::CopyIf(Value::is_string),
    },
    Fact {
        catalog: "limit.context",
        plugin: Some("limit.context"),
        opencode: Some("limit.context"),
        projection: Projection::CopyIf(Value::is_u64),
    },
    Fact {
        catalog: "limit.output",
        plugin: Some("limit.output"),
        opencode: Some("limit.output"),
        projection: Projection::CopyIf(Value::is_u64),
    },
    Fact {
        catalog: INPUT_LIMIT,
        plugin: Some("limit.input"),
        opencode: Some("limit.input"),
        projection: Projection::CopyIf(Value::is_u64),
    },
    Fact {
        catalog: "capability.input_modalities",
        plugin: Some("input_modalities"),
        opencode: Some("modalities.input"),
        projection: Projection::CopyIf(|v| {
            v.as_array()
                .is_some_and(|items| items.iter().all(Value::is_string))
        }),
    },
    Fact {
        catalog: REASONING_OPTIONS,
        plugin: Some("reasoning_options"),
        opencode: Some("reasoning_options"),
        projection: Projection::EffortOptions,
    },
    Fact {
        catalog: "capability.reasoning_default",
        plugin: Some("reasoning_default"),
        opencode: None,
        projection: Projection::EffortDefault,
    },
    Fact {
        catalog: PERSISTENT_REASONING,
        plugin: Some("persistent_reasoning"),
        opencode: None,
        projection: Projection::CopyIf(Value::is_boolean),
    },
    Fact {
        catalog: "capability.reasoning",
        plugin: None,
        opencode: Some("reasoning"),
        projection: Projection::CopyIf(Value::is_boolean),
    },
];

/// What OpenCode also needs to know of a model that models.dev doesn't list yet. A listed
/// model keeps models.dev's own values for these.
const NEW_MODEL_FACTS: &[(&str, &str)] = &[
    ("model.release_date", "release_date"),
    ("capability.attachment", "attachment"),
    ("capability.temperature", "temperature"),
    ("capability.tool_call", "tool_call"),
    ("capability.output_modalities", "modalities.output"),
];

/// How a request for the model goes out, which a provider can settle per model: the kind of
/// request, OpenCode's name for it, and the address.
const WIRE_FAMILY: &str = "wire.family";
const WIRE_NPM: &str = "wire.npm";
const WIRE_API: &str = "wire.api";
const WIRE_FACTS: &[&str] = &[WIRE_FAMILY, WIRE_NPM, WIRE_API];

/// The kinds of request a chat can go out as.
const CHAT_FAMILIES: &[&str] = &[
    "openai.responses",
    "openai.chat_completions",
    "anthropic.messages",
    "google.generate_content",
];

/// OpenCode's `provider` member for the model of `row`. `None` when the catalog hasn't verified
/// how its requests go out, or they aren't a chat's.
fn wire(row: &Row) -> Option<Value> {
    let fact = |key| {
        let fact = row.get(key)?;
        fact.get("value").unwrap_or(fact).as_str()
    };
    CHAT_FAMILIES.contains(&fact(WIRE_FAMILY)?).then(|| {
        let members = [("npm", fact(WIRE_NPM)), ("api", fact(WIRE_API))];
        members
            .into_iter()
            .filter_map(|(key, value)| Some((key.to_owned(), Value::from(value?))))
            .collect()
    })
}

type Row = BTreeMap<String, Value>;
type Planes = BTreeMap<(String, String), BTreeSet<String>>;

#[derive(Debug, Serialize, Deserialize)]
struct FactsFile {
    schema: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trust_id: Option<String>,
    catalog_version: i64,
    resolved_at_ms: i64,
    models: BTreeMap<String, Map<String, Value>>,
    sign_ins: BTreeMap<String, BTreeMap<String, Map<String, Value>>>,
}

impl FactsFile {
    fn same_facts(&self, other: &Self) -> bool {
        self.schema == other.schema
            && self.trust_id == other.trust_id
            && self.models == other.models
            && self.sign_ins == other.sign_ins
    }
}

fn split_model(id: &str) -> Option<(&str, &str)> {
    id.split_once('/')
        .filter(|(provider, model)| !provider.is_empty() && !model.is_empty())
}

/// Whether two JSON arrays hold the same items, in any order.
fn same_set(current: Option<&Value>, next: &Value) -> bool {
    let items = |value: &Value| {
        value
            .as_array()
            .map(|items| items.iter().map(Value::to_string).collect::<BTreeSet<_>>())
    };
    current
        .and_then(items)
        .is_some_and(|current| Some(current) == items(next))
}

fn put(row: &mut Map<String, Value>, key: &str, value: Value) {
    match key.split_once('.') {
        Some((group, field)) => {
            let group = row
                .entry(group)
                .or_insert_with(|| Value::Object(Map::new()));
            if !group.is_object() {
                *group = Value::Object(Map::new());
            }
            group
                .as_object_mut()
                .unwrap()
                .insert(field.to_string(), value);
        }
        None => {
            row.insert(key.to_string(), value);
        }
    }
}

fn project(
    row: &Row,
    ordinary: Option<&Row>,
    output: impl Fn(&Fact) -> Option<&'static str>,
) -> Map<String, Value> {
    let mut result = Map::new();
    for fact in FACTS {
        if let (Some(key), Some(value)) = (output(fact), fact.value(row)) {
            if ordinary.and_then(|row| fact.value(row)) != Some(value) {
                put(&mut result, key, value.clone());
            }
        }
    }
    result
}

struct Snapshot {
    ordinary: CatalogGetResponse,
    planes: Planes,
    facts: FactsFile,
}

impl Snapshot {
    fn new(ordinary: CatalogGetResponse) -> Self {
        let mut planes = Planes::new();
        let disclosures = ordinary
            .login_methods
            .iter()
            .map(|row| (&row.model, &row.auth_methods))
            .chain(
                ordinary
                    .curated
                    .iter()
                    .map(|row| (&row.model, &row.auth_methods)),
            );
        for (id, methods) in disclosures {
            if let Some((provider, _)) = split_model(id) {
                for method in methods {
                    planes
                        .entry((provider.to_string(), method.clone()))
                        .or_default()
                        .insert(id.clone());
                }
            }
        }
        // The disclosures determine which models belong to each sign-in method,
        // even when a plane has no overrides for them.
        let mut sign_ins = BTreeMap::<_, BTreeMap<_, _>>::new();
        for ((_, method), ids) in &planes {
            let rows = sign_ins.entry(method.clone()).or_default();
            rows.extend(ids.iter().map(|id| (id.clone(), Map::new())));
        }
        let facts = FactsFile {
            schema: 1,
            trust_id: ordinary.trust_id.clone(),
            catalog_version: ordinary.catalog_version,
            resolved_at_ms: ordinary.resolved_at_ms,
            models: ordinary
                .models
                .iter()
                .map(|(id, row)| (id.clone(), project(row, None, |fact| fact.plugin)))
                .collect(),
            sign_ins,
        };
        Self {
            ordinary,
            planes,
            facts,
        }
    }

    fn add_plane(
        &mut self,
        provider: &str,
        method: &str,
        reply: CatalogGetResponse,
    ) -> Result<(), &'static str> {
        let Some(plane) = &reply.plane else {
            return Err("missing catalog plane");
        };
        if plane.provider_id != provider || plane.auth_method != method {
            return Err("unexpected catalog plane");
        }
        if self.facts.trust_id != reply.trust_id {
            return Err("catalog trust changed between reads");
        }
        if self.facts.catalog_version != reply.catalog_version {
            return Err("catalog version changed between reads");
        }
        let rows = self
            .planes
            .remove(&(provider.to_string(), method.to_string()))
            .ok_or("unexpected or repeated catalog plane")?;
        let sign_in = self.facts.sign_ins.entry(method.to_string()).or_default();
        for id in rows {
            let changed = reply.models.get(&id).map_or_else(Map::new, |row| {
                project(row, self.ordinary.models.get(&id), |fact| fact.plugin)
            });
            sign_in.insert(id, changed);
        }
        Ok(())
    }

    fn render_models(&self, mut base: Value) -> Result<Value, &'static str> {
        let providers = base
            .as_object_mut()
            .ok_or("models.dev base must be an object")?;
        for (id, row) in &self.ordinary.models {
            let Some((provider_id, model_id)) = split_model(id) else {
                continue;
            };
            let Some(provider) = providers
                .get_mut(provider_id)
                .and_then(Value::as_object_mut)
            else {
                continue;
            };
            let projection = project(row, None, |fact| fact.opencode);
            if projection.is_empty() {
                continue;
            }
            let wiring: Map<String, Value> = ["npm", "api", "env"]
                .into_iter()
                .filter_map(|key| {
                    provider
                        .get(key)
                        .map(|value| (key.to_string(), value.clone()))
                })
                .collect();
            let models = provider
                .entry("models")
                .or_insert_with(|| Value::Object(Map::new()))
                .as_object_mut()
                .ok_or("models.dev provider's models must be an object")?;
            let listed = models.contains_key(model_id);
            let model = models
                .entry(model_id)
                .or_insert_with(|| {
                    let mut model = wiring;
                    model.insert("id".into(), model_id.into());
                    Value::Object(model)
                })
                .as_object_mut()
                .ok_or("models.dev model must be an object")?;
            for (key, value) in projection {
                if key == "reasoning_options" {
                    // Plugins read a flat list, but OpenCode validates a requested effort
                    // against the typed options before the provider plugin can run.
                    if value.as_array().is_some_and(|names| !names.is_empty()) {
                        let options = model.entry(key).or_insert_with(|| Value::Array(Vec::new()));
                        if options.is_null() {
                            *options = Value::Array(Vec::new());
                        }
                        let options = options
                            .as_array_mut()
                            .ok_or("models.dev reasoning_options must be an array")?;
                        if let Some(effort) =
                            options.iter_mut().find(|item| item["type"] == "effort")
                        {
                            effort["values"] = value;
                        } else {
                            options.push(serde_json::json!({"type":"effort", "values":value}));
                        }
                    }
                } else if matches!(key.as_str(), "limit" | "modalities") {
                    for (field, value) in value.as_object().unwrap() {
                        // models.dev lists modalities in its own order and the catalog
                        // sorts them: the same set keeps the base's list as it is.
                        if key == "modalities"
                            && same_set(model.get(&key).and_then(|group| group.get(field)), value)
                        {
                            continue;
                        }
                        put(model, &format!("{key}.{field}"), value.clone());
                    }
                } else {
                    model.insert(key, value);
                }
            }
            // Without its kind of request a new model's row stays incomplete, and OpenCode
            // leaves it out instead of sending requests the provider refuses.
            if let Some(wire) = wire(row).filter(|_| !listed) {
                model.insert("provider".into(), wire);
                for (fact, key) in NEW_MODEL_FACTS {
                    if let Some(value) = row.get(*fact).filter(|value| !value.is_null()) {
                        put(model, key, value.clone());
                    }
                }
            }
        }
        Ok(base)
    }
}

impl Snapshot {
    fn changes(&self, base: &Value, rendered: &Value) -> Vec<String> {
        let mut lines = Vec::new();
        let display =
            |value: Option<&Value>| value.map_or_else(|| "(absent)".into(), Value::to_string);
        for id in self.ordinary.models.keys() {
            let Some((provider, model)) = split_model(id) else {
                continue;
            };
            let model_at = |key: &str, doc: &Value| {
                let row = &doc[provider]["models"][model];
                key.split_once('.')
                    .map_or_else(|| row.get(key), |(group, field)| row.get(group)?.get(field))
                    .cloned()
            };
            for fact in FACTS {
                let Some(key) = fact.opencode.or(fact.plugin) else {
                    continue;
                };
                let before = model_at(key, base);
                let after = fact
                    .opencode
                    .and_then(|key| model_at(key, rendered))
                    .or_else(|| {
                        fact.plugin?;
                        fact.value(&self.ordinary.models[id]).cloned()
                    });
                if before != after {
                    lines.push(format!(
                        "{id} {key}: {} -> {}",
                        display(before.as_ref()),
                        display(after.as_ref())
                    ));
                }
            }
        }
        for (method, rows) in &self.facts.sign_ins {
            for (id, row) in rows {
                for fact in FACTS {
                    let Some(key) = fact.plugin else { continue };
                    let at = |row: &Map<String, Value>| {
                        key.split_once('.')
                            .map_or_else(
                                || row.get(key),
                                |(group, field)| row.get(group)?.get(field),
                            )
                            .cloned()
                    };
                    if let Some(after) = at(row) {
                        let before = self.facts.models.get(id).and_then(at);
                        lines.push(format!(
                            "{id} [{method}] {key}: {} -> {after}",
                            display(before.as_ref())
                        ));
                    }
                }
            }
        }
        lines
    }
}

fn append_page(
    first: &mut CatalogGetResponse,
    page: CatalogGetResponse,
) -> Result<(), &'static str> {
    if first.trust_id != page.trust_id {
        return Err("catalog trust changed between pages");
    }
    if first.catalog_version != page.catalog_version || first.source != page.source {
        return Err("catalog version or source changed between pages");
    }
    if first.next_page_token.is_none() || page.plane.is_some() {
        return Err("expected a continuation of the ordinary catalog read");
    }
    for (id, row) in page.models {
        if first.models.insert(id, row).is_some() {
            return Err("duplicate catalog model across pages");
        }
    }
    first.login_methods.extend(page.login_methods);
    first.curated.extend(page.curated);
    first.next_page_token = page.next_page_token;
    Ok(())
}
