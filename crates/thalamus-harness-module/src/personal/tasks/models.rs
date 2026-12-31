use super::super::{scopes, AppRequestError, AppRoute, Apps};
use super::{
    check_task, db, route_session_ref, Context, Entry, Model, Question, Refusal, Tasks, Window,
    PLUGIN_BUDGET,
};
use crate::{management::SessionScope, MODULE_ID};
use cortexkit_store::SqliteStore;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::Sha256;
use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};
use subc_client_rs::{CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, Principal, RouteTarget};

const ROUTING_BUDGET: Duration = Duration::from_secs(5);
const EPHEMERAL_LIFETIME_MS: u64 = 30_000;
/// The one task that may use the chat's own model. Routing refuses a question about any other that
/// names it.
const SUMMARY: &str = "magic-context.summary";

fn digest(key: &[u8], domain: &[u8], value: &impl Serialize) -> [u8; 32] {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(domain);
    mac.update(&serde_json::to_vec(value).expect("the input consists of JSON fields"));
    mac.finalize().into_bytes().into()
}

pub(super) fn question_digest(db: &SqliteStore, question: &Question) -> Result<[u8; 32], Refusal> {
    Ok(digest(&db::key(db)?, b"personal task\0", question))
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Names {
    Credential,
    Environment,
    Provider,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Oauth,
    Key,
    External,
    None,
    Unknown,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Address {
    Loopback,
    Private,
    Internet,
}

#[derive(Deserialize)]
struct SignIn {
    provider: String,
    names: Names,
    name: String,
    kind: Kind,
    address: Address,
}

impl SignIn {
    fn opaque(&self, key: &[u8], profile: &str) -> String {
        use std::fmt::Write;
        let mac = digest(
            key,
            b"personal sign-in\0",
            &(profile, &self.provider, &self.names, &self.name),
        );
        let mut id = String::from("si-");
        for byte in mac {
            write!(id, "{byte:02x}").expect("writing to a string cannot fail");
        }
        id
    }
}

#[derive(Deserialize, Serialize)]
struct ModelId {
    provider: String,
    model: String,
}

#[derive(Deserialize, Serialize)]
struct Price {
    input: f64,
    output: f64,
    cache_read: f64,
}

#[derive(Deserialize, Serialize)]
struct AppModel {
    provider: String,
    model: String,
    context: u64,
    output: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    input: Option<u64>,
    efforts: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    price_per_million: Option<Price>,
}

#[derive(Deserialize)]
pub(super) struct Inventory {
    complete: bool,
    default_model: Option<ModelId>,
    sign_ins: Vec<SignIn>,
    models: Vec<AppModel>,
}

impl Inventory {
    pub(super) async fn read(route: &AppRoute) -> Result<Self, AppRequestError> {
        let body = route
            .notice
            .request("personal_app/models", json!({}), PLUGIN_BUDGET, None)
            .await?;
        serde_json::from_value(body).map_err(|_| AppRequestError::Invalid)
    }

    pub(super) fn local_sign_in(&self, key: &[u8], profile: &str, entry: &Entry) -> Option<Value> {
        self.models.iter().find(|model| {
            model.provider == entry.provider
                && model.model == entry.model
                && entry
                    .effort
                    .as_ref()
                    .is_none_or(|effort| model.efforts.contains(effort))
        })?;
        let sign_in = self.sign_ins.iter().find(|sign_in| {
            sign_in.provider == entry.provider && sign_in.opaque(key, profile) == entry.sign_in
        })?;
        Some(json!({"names":sign_in.names,"name":sign_in.name}))
    }

    fn for_routing(&self, ids: &BTreeMap<&str, String>, window: &Window) -> Value {
        let sign_ins = self.sign_ins.iter().map(|one| json!({
            "id":ids[one.provider.as_str()],"provider":one.provider,"names":one.names,"kind":one.kind,"address":one.address,
        })).collect::<Vec<_>>();
        let models = self
            .models
            .iter()
            .filter_map(|model| {
                let id = ids.get(model.provider.as_str())?;
                let mut model = json!(model);
                model["sign_in"] = json!(id);
                Some(model)
            })
            .collect::<Vec<_>>();
        let mut inventory = json!({
            "format":1, "app":{"profile":window.profile,"harness":window.harness,"version":window.version},
            "read_at_ms":crate::now().0, "complete":self.complete && models.len() == self.models.len(),
            "sign_ins":sign_ins,"models":models,
        });
        if let Some(first) = &self.default_model {
            inventory["default_model"] = json!(first);
        }
        inventory
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Source {
    Configured,
    Chat,
    Covered,
}

#[derive(Deserialize, Serialize)]
struct Choice {
    #[serde(flatten)]
    entry: RoutingEntry,
    context: u64,
    output: u64,
    source: Source,
}

// Routing may include other information, but only the entry's named fields belong on this wire.
#[derive(Deserialize, Serialize)]
struct RoutingEntry {
    provider: String,
    model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    effort: Option<String>,
    sign_in: String,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum NoModel {
    InventoryIncomplete,
    CostUnknown,
    NotRunnable,
    TriedOut,
}

impl NoModel {
    /// The reason in words, for a person who asks why the work waits. Routing sends none.
    fn message(self, harness: &str, task: &str) -> String {
        let app = app_name(harness);
        match self {
            Self::InventoryIncomplete => format!("The list of {app}'s models can't be read yet."),
            Self::CostUnknown if task == SUMMARY => "No model is chosen for summaries.".into(),
            Self::CostUnknown => "No model is chosen for nightly work.".into(),
            Self::NotRunnable => format!("None of the chosen models can run in {app}."),
            Self::TriedOut => format!("Every model that could run in {app} has failed."),
        }
    }
}

#[derive(Deserialize, Serialize)]
struct NoChoice {
    code: NoModel,
    retryable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Answer {
    Choice(Choice),
    None(NoChoice),
}

fn app_name(harness: &str) -> &str {
    match harness {
        "opencode2" => "OpenCode",
        "pi" => "Pi",
        other => other,
    }
}

fn closed(harness: &str) -> Value {
    let message = format!("{} isn't open.", app_name(harness));
    json!({"none":{"code":"app_closed","retryable":true,"message":message}})
}

fn incomplete(harness: &str, task: &str) -> Value {
    let code = NoModel::InventoryIncomplete;
    let message = Some(code.message(harness, task));
    json!(Answer::None(NoChoice {
        code,
        retryable: true,
        message
    }))
}

fn unavailable() -> Value {
    json!({"none":{"code":"routing_unavailable","retryable":true,
        "message":"AI Model Routing doesn't say which model to use."}})
}

impl Tasks {
    pub(super) async fn model(
        &self,
        apps: &Apps,
        control: Option<&Arc<scopes::Connection>>,
        input: Model,
    ) -> Result<Value, Refusal> {
        let context = Context::read(apps, &input.chat)?;
        check_task(&input.task)?;
        let Some(window) = self.window(apps, &context).await else {
            return Ok(closed(&context.harness));
        };
        let Some(route) = window.live() else {
            return Ok(closed(&context.harness));
        };
        let inventory = match Inventory::read(&route).await {
            Ok(inventory) => inventory,
            Err(AppRequestError::Closed) => return Ok(closed(&context.harness)),
            Err(_) => return Ok(incomplete(&context.harness, &input.task)),
        };
        // Routing takes no list without it.
        if inventory.default_model.is_none() {
            return Ok(incomplete(&context.harness, &input.task));
        }
        let key = db::key(&apps.db)?;
        let ids = inventory
            .sign_ins
            .iter()
            .map(|one| (one.provider.as_str(), one.opaque(&key, &window.profile)))
            .collect();
        let mut question = json!({"task":input.task,"app_models":inventory.for_routing(&ids, &window),"tried":input.tried});
        let own = if input.task == SUMMARY {
            let reference = route_session_ref(&context.harness, &context.chat.session);
            let record = apps.runner.session(&reference)?;
            record.and_then(|record| record.head_selection.current)
        } else {
            None
        };
        if let Some(selection) = own {
            let offered = inventory.models.iter().find(|model| {
                model.provider == selection.provider && model.model == selection.model
            });
            if let Some((model, id)) = offered.zip(ids.get(selection.provider.as_str())) {
                // Pi names a chat without thinking "off", and lists no such effort for the
                // model. Routing takes a model only with an effort from its list.
                let effort = selection
                    .variant
                    .filter(|effort| model.efforts.contains(effort));
                question["chat_model"] = json!(Entry {
                    provider: selection.provider,
                    model: selection.model,
                    effort,
                    sign_in: id.clone(),
                });
            }
        }
        // The app may have reattached after a restart without opening the chat again.
        // Synchronize its stored scope before asking Routing.
        let Some(control) = control.filter(|control| control.supported) else {
            return Ok(unavailable());
        };
        if apps
            .owner
            .lock()
            .await
            .ensure_current(control.clone(), &apps.db)
            .await
            .is_err()
        {
            return Ok(unavailable());
        }
        if let Some(scope) = apps.scope(&context.chat.session)? {
            let scope = scope.route_scope();
            return Ok(ask(apps, &scope, question, &context.harness, &input.task).await);
        }
        let Some(scope) = ephemeral(apps, &context).await else {
            return Ok(unavailable());
        };
        let answer = ask(apps, &scope, question, &context.harness, &input.task).await;
        let _ = apps
            .owner
            .lock()
            .await
            .apply_records(
                vec![],
                vec![json!({"ref":scope.scope_ref,"scope_epoch":scope.epoch})],
            )
            .await;
        Ok(answer)
    }
}

async fn ephemeral(apps: &Apps, context: &Context) -> Option<SessionScope> {
    let epoch = apps.epoch().ok()?;
    let scope = SessionScope {
        owner: Principal::Reserved {
            module_id: MODULE_ID.into(),
        },
        scope_ref: format!("own-task-{}", uuid::Uuid::new_v4().simple()),
        epoch,
        project_id: context.project.clone(),
    };
    // The expiry covers a lost control connection or a shutdown before the explicit end.
    let mut record = json!({
        "ref":scope.scope_ref,"scope_epoch":epoch,"kind":"ephemeral","workdir":context.chat.folder,
        "attributes":{"personal":true},"expires_at_ms":crate::now().0.saturating_add(EPHEMERAL_LIFETIME_MS),
    });
    if let Some(project) = &scope.project_id {
        record["project_id"] = json!(project);
    }
    apps.owner
        .lock()
        .await
        .apply_records(vec![record], vec![])
        .await
        .ok()?;
    Some(scope)
}

async fn ask(
    apps: &Apps,
    scope: &SessionScope,
    question: Value,
    harness: &str,
    task: &str,
) -> Value {
    let reply = tokio::time::timeout(
        ROUTING_BUDGET,
        route(&apps.connection_file, scope, question),
    )
    .await;
    match reply {
        Ok(Some(mut answer)) => {
            if let Answer::None(none) = &mut answer {
                none.message
                    .get_or_insert_with(|| none.code.message(harness, task));
            }
            json!(answer)
        }
        _ => unavailable(),
    }
}

async fn route(connection_file: &Path, scope: &SessionScope, question: Value) -> Option<Answer> {
    let consumer = SubcConsumer::connect(connection_file, Default::default())
        .await
        .ok()?;
    let catalog = consumer.catalog_snapshot(None).await.ok()?;
    let mut routing = catalog.modules.into_iter().filter(|entry| {
        entry.is_running()
            && entry
                .capabilities
                .as_ref()
                .is_some_and(|caps| caps.provides.iter().any(|cap| cap == "routing/v1"))
    });
    let module_id = routing.next()?.module_id;
    if routing.next().is_some() {
        return None;
    }
    let options = CallOptions {
        scope: Some(scope.selector()),
        timeout: ROUTING_BUDGET,
        ..Default::default()
    };
    let body = consumer
        .call(
            RouteTarget::ManagementSurface { module_id },
            BindIdentity::new(MODULE_ID, "personal-task-routing"),
            json!({"method":"route.personal_model","params":question})
                .to_string()
                .into_bytes(),
            options,
        )
        .await
        .inspect_err(|error| {
            tracing::warn!(target: "personal", %error, "AI Model Routing refused to name a model for background work");
        })
        .ok()?;
    let mut reply: Value = serde_json::from_slice(&body).ok()?;
    let answer = reply.get_mut("result").map(Value::take).unwrap_or(reply);
    serde_json::from_value(answer).ok()
}
