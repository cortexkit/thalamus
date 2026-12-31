use super::{
    super::{plan, profiles::Profile, scopes, Apps, SCOPE_CAPABILITY},
    away, Tools,
};
use crate::runner::{PersonalCatalog, Refusal};
use serde_json::{json, Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync, time::Instant};

const FRESH_FOR: Duration = Duration::from_secs(60);
type Providers = Vec<(String, Value)>;
type Folder = Arc<sync::Mutex<Option<Entry>>>;
type FolderKey = (PathBuf, &'static str);

struct Entry {
    asked_at: Instant,
    providers: Providers,
    answer: Value,
}

impl Entry {
    fn is_fresh(&self) -> bool {
        self.asked_at.elapsed() < FRESH_FOR
    }

    /// Whether an app that connected at `since` gets this answer. One that the person just
    /// started keeps the tools for as long as it runs, so it gets what is true now.
    fn serves(&self, since: Instant) -> bool {
        self.asked_at >= since && self.is_fresh()
    }
}

#[derive(Default)]
pub(super) struct Cache {
    folders: Mutex<BTreeMap<FolderKey, Folder>>,
    collisions: Mutex<BTreeSet<String>>,
}

impl Tools {
    pub(in crate::personal) async fn folder(
        &self,
        apps: &Apps,
        connection: Arc<scopes::Connection>,
        folder: PathBuf,
        profile: &Profile,
        since: Instant,
    ) -> Result<Value, Refusal> {
        let harness = profile.app.harness();
        let entry = self.catalogs.entry((folder.clone(), harness));
        let mut entry = entry.lock().await;
        let catalog = tokio::time::timeout(Duration::from_secs(2), apps.catalogs.catalog())
            .await
            .map_err(|_| away())?
            .map_err(|_| away())?;
        let providers = installed(&catalog, &plan::order());
        let older = too_old(&catalog, &plan::order());
        let told = |mut answer: Value| {
            if !older.is_empty() {
                answer["too_old"] = json!(older);
            }
            answer
        };
        if let Some(entry) = entry
            .as_ref()
            .filter(|entry| entry.serves(since) && entry.providers == providers)
        {
            return Ok(told(entry.answer.clone()));
        }
        let now = Instant::now();
        let order: Vec<_> = providers.iter().map(|(id, _)| id.clone()).collect();
        let answer = if order.is_empty() {
            json!({"tools": [], "missing": []})
        } else {
            let carries = order.iter().any(|id| id == plan::MAGIC_CONTEXT);
            let scope = apps
                .begin_catalog_scope(connection, &folder, &catalog, carries)
                .await?;
            let setting = apps
                .choices
                .guidance(&profile.profile_id, scope.project_id.as_deref());
            let route_scope = scope.route_scope();
            let ask = |has_parent| {
                apps.runner.personal_catalog_tools(
                    plan::items(&order, &setting, true, has_parent),
                    &order,
                    harness,
                    &route_scope,
                )
            };
            let (main, subagent) = tokio::join!(ask(false), async {
                if profile.app == super::super::profiles::App::Opencode2 {
                    Some(ask(true).await)
                } else {
                    None
                }
            });
            apps.end_catalog_scope(&scope).await?;
            self.catalogs.merge(&order, &main, subagent.as_ref())
        };
        *entry = Some(Entry {
            asked_at: now,
            providers,
            answer: answer.clone(),
        });
        Ok(told(answer))
    }
}

/// The providers that run here in a version from before people's own apps.
fn too_old(catalog: &Value, order: &[String]) -> Vec<String> {
    let declares = |module: &Value| {
        let provides = module["capabilities"]["provides"].as_array()?;
        // A module that hasn't said what it provides may just be starting.
        (!provides.is_empty()).then(|| provides.iter().any(|cap| cap == SCOPE_CAPABILITY))
    };
    order
        .iter()
        .filter(|name| {
            catalog["modules"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|module| module["module_id"].as_str() == Some(name))
                .and_then(declares)
                == Some(false)
        })
        .cloned()
        .collect()
}

fn installed(catalog: &Value, order: &[String]) -> Providers {
    let modules = catalog["modules"].as_array();
    order
        .iter()
        .filter_map(|name| {
            let module = modules?
                .iter()
                .find(|module| module["module_id"].as_str() == Some(name))?;
            if !module["capabilities"]["provides"]
                .as_array()?
                .iter()
                .any(|cap| cap == SCOPE_CAPABILITY)
            {
                return None;
            }
            // Notice a provider that was replaced even if it came back between requests.
            Some((
                name.clone(),
                json!([module["incarnation"], module["spawn"]]),
            ))
        })
        .collect()
}

impl Cache {
    fn entry(&self, key: FolderKey) -> Folder {
        let mut folders = self.folders.lock().unwrap();
        folders.retain(|_, entry| {
            Arc::strong_count(entry) > 1
                || entry
                    .try_lock()
                    .is_ok_and(|entry| entry.as_ref().is_some_and(Entry::is_fresh))
        });
        folders.entry(key).or_default().clone()
    }

    fn merge(
        &self,
        order: &[String],
        main: &PersonalCatalog,
        subagent: Option<&PersonalCatalog>,
    ) -> Value {
        let subagent = subagent.unwrap_or(main);
        let missing: Vec<_> = order
            .iter()
            .filter(|id| main.missing.contains(id) || subagent.missing.contains(id))
            .collect();
        let main_names = names(main);
        let subagent_names = names(subagent);
        let mut seen = BTreeSet::new();
        let mut tools = Vec::new();
        for id in order {
            for (catalog, opposite, is_main) in [
                (main, &subagent_names, true),
                (subagent, &main_names, false),
            ] {
                let Some((_, rows)) = catalog.tools.iter().find(|(provider, _)| provider == id)
                else {
                    continue;
                };
                for row in rows {
                    let Some(name) = row["name"].as_str() else {
                        continue;
                    };
                    if !is_main && main_names.contains_key(name) {
                        continue;
                    }
                    if !seen.insert(name) {
                        continue;
                    }
                    let counterpart = opposite.get(name).copied();
                    if counterpart.is_some_and(|other| {
                        other["description"] != row["description"]
                            || other["input_schema"] != row["input_schema"]
                    }) && self.collisions.lock().unwrap().insert(name.to_owned())
                    {
                        tracing::warn!(target: "personal", tool = name, "personal plans disagree on a tool; using the main chat's definition");
                    }
                    tools.push(display_tool(
                        row,
                        counterpart
                            .is_none()
                            .then_some(if is_main { "chat" } else { "subagent" }),
                    ));
                }
            }
        }
        json!({"tools": tools, "missing": missing})
    }
}

fn names(catalog: &PersonalCatalog) -> BTreeMap<&str, &Value> {
    catalog
        .tools
        .iter()
        .flat_map(|(_, rows)| rows)
        .filter_map(|row| row["name"].as_str().map(|name| (name, row)))
        .collect()
}

fn display_tool(row: &Value, only: Option<&str>) -> Value {
    let mut tool = Map::new();
    for key in [
        "name",
        "description",
        "input_schema",
        "schema_digest",
        "reply",
    ] {
        if let Some(value) = row.get(key) {
            tool.insert(key.into(), value.clone());
        }
    }
    // The app may run a call of such a tool again after a restart cut it off.
    if row["execution_mode"] == "pure" {
        tool.insert("pure".into(), json!(true));
    }
    let stands_in = row["capabilities"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .find_map(|tag| {
            tag.strip_prefix("aft:stands_in.")?
                .strip_suffix("/v1")
                .filter(|kind| !kind.is_empty())
        });
    if let Some(kind) = stands_in {
        tool.insert("stands_in".into(), json!(kind));
    }
    // Only Pi's route asks for it (`harness-display/v1`), so OpenCode's tools have none.
    let output = &row["_meta"]["cortexkit/harness-display"]["output_schema"];
    if output.is_object() {
        tool.insert("output_schema".into(), output.clone());
    }
    if let Some(only) = only {
        tool.insert("only".into(), json!(only));
    }
    Value::Object(tool)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn personal_folder_tools_keep_plan_order_and_use_the_main_chats_tool_definition() {
        let order = plan::order();
        let main = PersonalCatalog {
            tools: vec![
                (
                    "aft".into(),
                    vec![
                        json!({"name":"read", "description":"Keep  this text.", "input_schema":{"type":"object","properties":{"path":{"type":"string"}}}, "capabilities":["aft:stands_in.read/v1"], "execution_mode":"pure",
                            "_meta":{"cortexkit/harness-display":{"output_schema":{"type":"string"}}}}),
                    ],
                ),
                (
                    "magic-context".into(),
                    vec![
                        json!({"name":"ctx_reduce", "description":"Keep a note.", "execution_mode":"mutating"}),
                    ],
                ),
            ],
            missing: Vec::new(),
        };
        let subagent = PersonalCatalog {
            tools: vec![(
                "aft".into(),
                vec![
                    json!({"name":"read", "description":"Different"}),
                    json!({"name":"subagent_tool", "stands_in":"read"}),
                ],
            )],
            missing: vec!["magic-context".into()],
        };
        let cache = Cache::default();
        let actual = cache.merge(&order, &main, Some(&subagent));
        assert_eq!(
            actual,
            json!({
                "tools":[
                    {"name":"read","description":"Keep  this text.","input_schema":{"type":"object","properties":{"path":{"type":"string"}}},"stands_in":"read","pure":true,"output_schema":{"type":"string"}},
                    {"name":"subagent_tool","only":"subagent"},
                    {"name":"ctx_reduce","description":"Keep a note.","only":"chat"},
                ],
                "missing":["magic-context"],
            })
        );
        assert_eq!(
            *cache.collisions.lock().unwrap(),
            BTreeSet::from(["read".into()])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_app_that_just_started_gets_a_new_list_and_one_that_asks_again_the_kept_one() {
        let entry = Entry {
            asked_at: Instant::now(),
            providers: Vec::new(),
            answer: Value::Null,
        };
        let running = Instant::now();
        assert!(entry.serves(running));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(entry.serves(running) && !entry.serves(Instant::now()));
        tokio::time::advance(FRESH_FOR).await;
        assert!(!entry.serves(running));
    }

    #[test]
    fn personal_folder_probe_ignores_absent_and_non_personal_providers() {
        let order = vec![
            "first".into(),
            "absent".into(),
            "old".into(),
            "starting".into(),
            "slow".into(),
        ];
        let catalog = json!({"modules":[
            {"module_id":"slow","incarnation":11,"capabilities":{"provides":["scope-personal/v1"]}},
            {"module_id":"old","capabilities":{"provides":["tool-provider/v1"]}},
            {"module_id":"starting","capabilities":{"provides":[]}},
            {"module_id":"first","incarnation":10,"capabilities":{"provides":["scope-personal/v1"]}},
        ]});
        assert_eq!(
            installed(&catalog, &order),
            vec![
                ("first".into(), json!([10, null])),
                ("slow".into(), json!([11, null]))
            ]
        );
        assert_eq!(too_old(&catalog, &order), ["old"]);
    }
}
