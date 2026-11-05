//! Frozen owner catalogs and the module-owned execution/Push route.
use crate::lanes::Runner;
use crate::{management::SharedLedger, Error};
use async_trait::async_trait;
use cortexkit_role_tool_provider::{
    call::SchemaPin,
    catalog::{check_reply, reply_deadline_ms, CatalogAnswer, CatalogRequest, CatalogTool},
    result::ResultFormat,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use subc_client_rs::ConsumerIdentity;
use thalamus_harness::{contract::*, ledger::*};
use tokio::sync::{mpsc, oneshot, Mutex};

// The provider protocol recommends no wait budget for ordinary tools. Use this
// fallback only when the owner omitted reply metadata, never instead of a declaration.
pub const UNDECLARED_REPLY_MS: u64 = 120_000;
pub const RELAY_MARGIN_MS: u64 = 5_000;
/// The `module_id` a catalog gives a tool the runner itself defines, such as
/// `submit_result`, which the plugin answers without calling any provider.
pub const RUNNER_TOOL_MODULE: &str = "thalamus-harness";

/// A catalog with no tools, in the shape the plugin reads.
pub fn empty_catalog() -> Value {
    json!({"tools":[],"fallback_ms":UNDECLARED_REPLY_MS,"relay_margin_ms":RELAY_MARGIN_MS,"held_calls":true})
}
pub const DISCOVERY_MS: u64 = 30_000;

#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub enabled: bool,
    pub connection_file: Option<PathBuf>,
    pub project_root: Option<PathBuf>,
}

/// The module's nonce proves who forwards a call, not which agent authorized it.
/// Every route must also carry core's agent scope, checked by the daemon.
fn module_identity() -> Result<ConsumerIdentity, Error> {
    let nonce =
        subc_os::launch_nonce()?.ok_or("native tools require supervised module identity")?;
    Ok(ConsumerIdentity {
        module_id: crate::config::ModuleMode::running().module_id().into(),
        launch_nonce: nonce.value().to_owned(),
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Outcome {
    Completed {
        result: Value,
    },
    ProviderUnavailable {
        provider: String,
        message: String,
    },
    ProviderError {
        code: String,
        message: String,
        detail: Value,
    },
    DeadlineExceeded,
    Cancelled,
    OutcomeUnknown {
        code: String,
    },
    SessionScopeMissing,
}
impl Outcome {
    fn unavailable_for(module_id: &str) -> Self {
        Self::ProviderUnavailable {
            provider: module_id.into(),
            message: format!("provider_unavailable: {module_id}"),
        }
    }
    fn unavailable() -> Self {
        Self::unavailable_for("daemon")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<serde_json::Map<String, Value>>,
    #[serde(default)]
    pub allow: Allow,
    /// The provider module that owns this entry: the entry is fetched from exactly that
    /// module. A fetch-plan item names its provider this way.
    pub module_id: String,
}
impl Default for Allow {
    fn default() -> Self {
        Self::All(All::All)
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum Allow {
    Names(Vec<String>),
    All(All),
}
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub enum All {
    #[serde(rename = "all")]
    All,
}
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Registration {
    pub module_id: String,
    pub preset: Option<String>,
    pub names: Vec<String>,
    pub dropped: Vec<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "error", rename_all = "snake_case")]
pub enum OpenSessionError {
    NativePresetInvalid { module_id: String, preset: String },
    NativeToolNameCollision { name: String },
    NativeCatalogUnavailable { module_id: String },
    NativeCatalogRefused { module_id: String, code: String },
    ScopeNotCarrier,
}
impl OpenSessionError {
    pub fn reply(&self) -> Value {
        let mut reply = serde_json::to_value(self).expect("native refusal is JSON");
        reply["ok"] = json!(false);
        if matches!(self, Self::NativeCatalogUnavailable { .. }) {
            reply["retryable"] = json!(true);
        }
        reply
    }
}

#[async_trait]
pub trait Route: Send + Sync {
    async fn request(&self, body: Value, timeout: Duration) -> Result<Value, Outcome>;
    async fn close(&self);
    fn is_closed(&self) -> bool {
        false
    }
}
pub struct OpenedRoute {
    pub route: Arc<dyn Route>,
    pub pushes: mpsc::Receiver<Value>,
}
#[async_trait]
pub trait Provider: Send + Sync {
    async fn modules(&self) -> Result<Vec<String>, Outcome>;
    /// Modules whose manifest declares `system-text-default/v1`: they answer a
    /// `system_text` item that names no preset with their default text. A provider
    /// without daemon access knows of none.
    async fn system_text_default_modules(&self) -> Result<Vec<String>, Outcome> {
        Ok(Vec::new())
    }
    /// Open a route to tool module `module_id` under `scope`, bound for one session as
    /// `bind` says ([`tool_bind`]), or for no session (a catalog read) when it's `None`.
    async fn open(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome>;
}

/// The harness name a session's tool routes bind with, to every module but the session's
/// own compaction provider. Tool modules namespace per-session state by it (AFT keeps
/// tasks and undo history under it), so it stays what they have always seen.
pub(crate) const TOOL_HARNESS: &str = "opencode";

/// A session's compaction provider and the identity its compaction route binds with.
#[derive(Clone, Debug)]
pub struct CompactionBind {
    pub provider: String,
    pub identity: subc_protocol::BindIdentity,
}

/// The identity a tool route to `module_id` binds with for a session whose host knows it
/// as `host_session`. A route to the session's own compaction provider binds exactly the
/// identity the session's compaction route does: a module serving both roles keys one
/// session's state by that identity, so another one would show it a second, empty session
/// (its `ctx_note` and `ctx_expand` would find nothing). Every other module gets
/// [`TOOL_HARNESS`] and the host's session id, as before.
pub(crate) fn tool_bind(
    module_id: &str,
    host_session: &str,
    compaction: Option<&CompactionBind>,
) -> subc_protocol::BindIdentity {
    match compaction {
        Some(compaction) if compaction.provider == module_id => compaction.identity.clone(),
        _ => subc_protocol::BindIdentity::new(TOOL_HARNESS, host_session),
    }
}

/// Reaches tool modules through the daemon. A route names no project: each session's
/// route opens under that session's scope, which carries its folder.
pub struct SubcProvider {
    connection_file: PathBuf,
}
impl SubcProvider {
    /// A provider reaching tool modules through the daemon at `connection_file`.
    pub fn shared(connection_file: PathBuf) -> Arc<dyn Provider> {
        Arc::new(Self { connection_file })
    }

    pub fn from_config(config: &Config) -> Result<Option<Arc<dyn Provider>>, Error> {
        if !config.enabled {
            return Ok(None);
        }
        let absolute = |path: &Option<PathBuf>| -> Result<PathBuf, Error> {
            Ok(path
                .as_ref()
                .filter(|p| p.is_absolute())
                .ok_or("native tool paths must be absolute")?
                .clone())
        };
        Ok(Some(Arc::new(Self {
            connection_file: absolute(&config.connection_file)?,
        })))
    }
}
mod subc_route;
/// Build the route-open request sent to a tool provider.
#[doc(hidden)]
pub fn route_open_body(
    module_id: &str,
    native_session_id: Option<&str>,
    scope: Option<&crate::management::SessionScope>,
    identity: ConsumerIdentity,
) -> Result<Value, Outcome> {
    let bind = native_session_id.map(|id| subc_protocol::BindIdentity::new(TOOL_HARNESS, id));
    subc_route::open_body(module_id, bind.as_ref(), scope, identity)
}
/// The reason a provider's reply holds the call, when the reply is a held reply
/// this harness should wait on. Only a tool that answers in `tool-result/v1` can
/// hold a call; a `held` member in any other tool's reply is that tool's own
/// answer and is passed through unchanged.
fn held_reason<'a>(tool: &CatalogTool, reply: &'a Value) -> Option<&'a str> {
    reply["held"]["reason"]
        .as_str()
        .filter(|_| tool.result_format == Some(ResultFormat::ToolResultV1))
}
/// Text that replaces a refusal's message over tool-provider's 64 KiB limit. Unlike a
/// result's size error, it doesn't say the tool ran: a refusal claims no execution.
const REFUSAL_DISCARDED: &str = "The tool call was refused, and the refusal's message exceeded 64 KiB and was discarded. The call must not be repeated just to see the message.";

/// A provider's answer as the model may see it, under tool-provider's 64 KiB limit
/// (`result::MAX_MODEL_VISIBLE_BYTES`, inclusive). The size is measured on the body as
/// the provider returned it, before any rendering, with the measure its negotiated
/// format names. An oversized result is discarded whole and the call ends as a
/// `tool_result_too_large` error, carrying the measured bytes and the limit, whose text
/// says the tool ran and must not be run again just to see the output. An oversized
/// refusal keeps its code and only its message is replaced. Nothing is shortened and the
/// call is never sent again.
fn bounded(tool: &CatalogTool, outcome: Outcome) -> Outcome {
    use cortexkit_role_llm_runner::tool_result_limit as limit;
    use cortexkit_role_tool_provider::result;
    match outcome {
        Outcome::Completed { result: reply } => {
            let body = reply.get("result").unwrap_or(&reply);
            let decoded = (tool.result_format == Some(ResultFormat::ToolResultV1))
                .then(|| serde_json::from_value::<result::ToolResult>(body.clone()).ok())
                .flatten();
            let bytes = match &decoded {
                Some(decoded) => result::model_visible_bytes(decoded),
                None => result::legacy_model_visible_bytes(body),
            };
            if bytes <= limit::MAX_MODEL_VISIBLE_BYTES {
                return Outcome::Completed { result: reply };
            }
            Outcome::ProviderError {
                code: cortexkit_role_llm_runner::errors::tool_result_reasons::TOOL_RESULT_TOO_LARGE
                    .into(),
                message: limit::OUTPUT_DISCARDED.into(),
                detail: serde_json::to_value(limit::SizeError::new(bytes))
                    .expect("a size error is JSON"),
            }
        }
        Outcome::ProviderError {
            code,
            message,
            detail,
        } if limit::refusal_oversized(&message) => Outcome::ProviderError {
            code,
            message: REFUSAL_DISCARDED.into(),
            detail,
        },
        other => other,
    }
}

#[async_trait]
impl Provider for SubcProvider {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        subc_route::modules(&self.connection_file).await
    }
    async fn system_text_default_modules(&self) -> Result<Vec<String>, Outcome> {
        subc_route::system_text_default_modules(&self.connection_file).await
    }
    async fn open(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        if scope.is_none() {
            return Err(Outcome::SessionScopeMissing);
        }
        subc_route::open(
            &self.connection_file,
            module_id,
            bind,
            scope,
            module_identity().map_err(|_| Outcome::unavailable_for(module_id))?,
        )
        .await
    }
}

/// Where a provider's own notices for a session go: to the session's host, which
/// delivers each one as a message. The ledger refuses a notice unless this session
/// called the provider that sent it.
#[derive(Clone)]
pub enum NoticeTarget {
    OpenCode(Runner),
    /// A session on a host the runner drives, by the session's host key: a person's own
    /// Pi process attached to the runner, or a session on the module's OpenCode 2 server.
    Host(Arc<dyn crate::runner::host::Host>, String),
}
impl From<Runner> for NoticeTarget {
    fn from(runner: Runner) -> Self {
        Self::OpenCode(runner)
    }
}
impl From<thalamus_harness_opencode::runner::Runner> for NoticeTarget {
    fn from(runner: thalamus_harness_opencode::runner::Runner) -> Self {
        Self::OpenCode(runner.into())
    }
}
impl NoticeTarget {
    async fn submit(&self, session: &SessionHandle, request: DeliveryRequest) {
        match self {
            Self::OpenCode(runner) => {
                let _ = runner.submit(session, request).await;
            }
            Self::Host(host, key) => {
                let _ = host.deliver(key, request).await;
            }
        }
    }
}

pub struct Lane {
    entries: Vec<Arc<OwnerLane>>,
    registrations: Vec<Registration>,
}

type DispatchRecorder<'a> = dyn Fn(&str, &str) -> Result<(), ()> + Send + Sync + 'a;

/// The provider sees the model id for display and the durable part id for identity.
pub(crate) struct CallIdentity<'a> {
    pub tool_call_id: &'a str,
    pub call_key: &'a str,
    pub record: Option<&'a DispatchRecorder<'a>>,
}
#[derive(Debug, Hash, PartialEq, Eq)]
struct CatalogCacheKey {
    module_id: String,
    preset: Option<String>,
    params_digest: String,
}
fn catalog_request(selection: &Selection) -> CatalogRequest {
    let mut request = CatalogRequest::new(selection.params.clone().unwrap_or_default());
    if let Some(preset) = &selection.preset {
        request = request.with_preset(preset);
    }
    request
}
fn catalog_cache_key(module_id: &str, request: &CatalogRequest) -> CatalogCacheKey {
    let request_value = serde_json::to_value(request).expect("catalog request is JSON");
    let params = serde_json::to_vec(&request_value["params"]).expect("catalog params are JSON");
    CatalogCacheKey {
        module_id: module_id.into(),
        preset: request.preset.clone(),
        params_digest: format!("{:x}", Sha256::digest(params)),
    }
}
pub(crate) async fn fetch_catalog(
    provider: &Arc<dyn Provider>,
    module_id: &str,
    scope: &crate::management::SessionScope,
    request: CatalogRequest,
) -> Result<CatalogAnswer, OpenSessionError> {
    fetch_catalog_inner(provider, module_id, scope, request, false).await
}

pub(crate) async fn fetch_plan_catalog(
    provider: &Arc<dyn Provider>,
    module_id: &str,
    scope: &crate::management::SessionScope,
    request: CatalogRequest,
) -> Result<PlanCatalogAnswer, OpenSessionError> {
    // Plan admission reports the catalog's refusal by name; legacy discovery
    // keeps its existing unavailable/refused distinction.
    let wire: Value = fetch_catalog_inner(provider, module_id, scope, request, true).await?;
    let invalid = |field: &str| OpenSessionError::NativeCatalogRefused {
        module_id: module_id.into(),
        code: field.into(),
    };
    // The runner owns these wire types independently of the tool-provider release.
    // Decode the new member before the older catalog type can discard it.
    let user_commands: Vec<cortexkit_role_llm_runner::user_commands::UserCommand> =
        match wire.get("user_commands") {
            None => vec![],
            Some(value) => {
                serde_json::from_value(value.clone()).map_err(|_| invalid("user_commands"))?
            }
        };
    let mut names = std::collections::BTreeSet::new();
    for command in &user_commands {
        command.check().map_err(invalid)?;
        if !names.insert(&command.name) {
            return Err(invalid("user_commands.name"));
        }
    }
    let catalog: CatalogAnswer =
        serde_json::from_value(wire).map_err(|_| OpenSessionError::NativeCatalogUnavailable {
            module_id: module_id.into(),
        })?;
    if catalog
        .tools
        .iter()
        .any(|tool| tool.name == "user_command.invoke")
    {
        return Err(invalid("tools.name"));
    }
    Ok(PlanCatalogAnswer {
        catalog,
        user_commands,
    })
}

pub(crate) struct PlanCatalogAnswer {
    pub catalog: CatalogAnswer,
    pub user_commands: Vec<cortexkit_role_llm_runner::user_commands::UserCommand>,
}

async fn fetch_catalog_inner<T: serde::de::DeserializeOwned>(
    provider: &Arc<dyn Provider>,
    module_id: &str,
    scope: &crate::management::SessionScope,
    request: CatalogRequest,
    preserve_refusal: bool,
) -> Result<T, OpenSessionError> {
    let unavailable = || OpenSessionError::NativeCatalogUnavailable {
        module_id: module_id.into(),
    };
    // Discovery routes never execute a tool and are closed before a host launches.
    let opened =
        provider
            .open(module_id, None, Some(scope))
            .await
            .map_err(|outcome| match outcome {
                Outcome::ProviderError { code, .. } if code == "scope_not_carrier" => {
                    OpenSessionError::ScopeNotCarrier
                }
                Outcome::ProviderError { code, .. } if preserve_refusal => {
                    OpenSessionError::NativeCatalogRefused {
                        module_id: module_id.into(),
                        code,
                    }
                }
                _ => unavailable(),
            })?;
    let answer = opened
        .route
        .request(
            json!({"name":"tool.catalog","arguments":request}),
            Duration::from_millis(DISCOVERY_MS),
        )
        .await;
    opened.route.close().await;
    let answer = answer.map_err(|outcome| match outcome {
        Outcome::ProviderError { code, detail, .. }
            if code == "invalid_request"
                && detail["field"] == "preset"
                && request.preset.is_some() =>
        {
            OpenSessionError::NativePresetInvalid {
                module_id: module_id.into(),
                preset: request.preset.clone().unwrap(),
            }
        }
        Outcome::ProviderError { code, .. } if preserve_refusal => {
            OpenSessionError::NativeCatalogRefused {
                module_id: module_id.into(),
                code,
            }
        }
        _ => unavailable(),
    })?;
    // Tool providers may use the standard result envelope on a routed reply.
    let answer = answer.get("result").cloned().unwrap_or(answer);
    serde_json::from_value(answer).map_err(|_| unavailable())
}
async fn cached_catalog(
    provider: &Arc<dyn Provider>,
    module_id: &str,
    scope: &crate::management::SessionScope,
    request: CatalogRequest,
    cache: &mut HashMap<CatalogCacheKey, Result<Arc<CatalogAnswer>, OpenSessionError>>,
) -> Result<Arc<CatalogAnswer>, OpenSessionError> {
    let key = catalog_cache_key(module_id, &request);
    if let Some(answer) = cache.get(&key) {
        return answer.clone();
    }
    let answer = fetch_catalog(provider, module_id, scope, request)
        .await
        .map(Arc::new);
    cache.insert(key, answer.clone());
    answer
}
#[derive(Clone)]
struct OwnerContext {
    provider: Arc<dyn Provider>,
    ledger: SharedLedger,
    scope: crate::management::SessionScope,
    compaction: Option<CompactionBind>,
    calls: Arc<Mutex<std::collections::HashMap<String, oneshot::Sender<()>>>>,
    closed: Arc<std::sync::atomic::AtomicBool>,
}
#[derive(Default, Serialize, Deserialize)]
struct HeldInbox {
    cursor: Option<cortexkit_role_tool_provider::late_results::Cursor>,
    seen: std::collections::BTreeSet<[String; 4]>,
    results: std::collections::BTreeMap<String, Value>,
    mixed: bool,
}

fn held_result(entry: &cortexkit_role_tool_provider::late_results::LateEntry) -> Option<Value> {
    let text = match entry.kind.as_str() {
        "result" => return Some(entry.result.clone().unwrap_or_else(|| json!({"content":[{"type":"text","text":format!("The provider retained only the call outcome: {}.", entry.outcome.as_deref().unwrap_or("unknown"))}]}))),
        "not_started" => "The call never ran.",
        "expired" => "The call's answer expired.",
        _ => return None,
    };
    Some(json!({"content":[{"type":"text","text":text}],"isError":true}))
}

struct OwnerLane {
    intake: Mutex<()>,
    held: std::sync::Mutex<
        std::collections::BTreeMap<String, cortexkit_role_llm_runner::run::HeldCall>,
    >,
    tools: Vec<CatalogTool>,
    module_id: String,
    preset: Option<String>,
    provider: Arc<dyn Provider>,
    ledger: SharedLedger,
    route: Mutex<Option<Arc<dyn Route>>>,
    calls: Arc<Mutex<std::collections::HashMap<String, oneshot::Sender<()>>>>,
    closed: Arc<std::sync::atomic::AtomicBool>,
    scope: crate::management::SessionScope,
    /// The session's compaction provider and its compaction route's identity, which
    /// decide the identity this module's routes bind with ([`tool_bind`]).
    compaction: Option<CompactionBind>,
}
impl Lane {
    /// Keep the frozen catalog, but retire every old-epoch route and notice subscription.
    pub(crate) async fn rebind(&self, scope: crate::management::SessionScope) -> Arc<Self> {
        self.close().await;
        let calls = Arc::new(Mutex::new(std::collections::HashMap::new()));
        let closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        Arc::new(Self {
            entries: self
                .entries
                .iter()
                .map(|entry| {
                    Arc::new(OwnerLane {
                        intake: Mutex::new(()),
                        held: Default::default(),
                        tools: entry.tools.clone(),
                        module_id: entry.module_id.clone(),
                        preset: entry.preset.clone(),
                        provider: entry.provider.clone(),
                        ledger: entry.ledger.clone(),
                        route: Mutex::new(None),
                        calls: calls.clone(),
                        closed: closed.clone(),
                        scope: scope.clone(),
                        compaction: entry.compaction.clone(),
                    })
                })
                .collect(),
            registrations: self.registrations.clone(),
        })
    }
    /// Freeze a session's tools from `selections`. `compaction` names the session's
    /// compaction provider and its compaction route's identity, which that module's tool
    /// routes then bind with too ([`tool_bind`]).
    pub async fn freeze(
        provider: Arc<dyn Provider>,
        ledger: SharedLedger,
        scope: crate::management::SessionScope,
        selections: &[Selection],
        compaction: Option<CompactionBind>,
    ) -> Result<Arc<Self>, OpenSessionError> {
        let mut entries = Vec::new();
        let mut registrations = Vec::new();
        let mut names = HashSet::new();
        let mut catalog_cache = HashMap::new();
        let calls = Arc::new(Mutex::new(Default::default()));
        let closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let owner_context = OwnerContext {
            provider: provider.clone(),
            ledger: ledger.clone(),
            scope: scope.clone(),
            compaction,
            calls: calls.clone(),
            closed: closed.clone(),
        };
        for selection in selections {
            let module_id = selection.module_id.clone();
            // A named module is fetched directly; any failure but a refused preset is
            // reported as that module's catalog being unavailable.
            let catalog = cached_catalog(
                &provider,
                &module_id,
                &scope,
                catalog_request(selection),
                &mut catalog_cache,
            )
            .await
            .map_err(|error| match error {
                OpenSessionError::NativePresetInvalid { .. } => error,
                _ => OpenSessionError::NativeCatalogUnavailable {
                    module_id: module_id.clone(),
                },
            })?;
            let entry =
                OwnerLane::freeze(owner_context.clone(), module_id.clone(), selection, catalog)
                    .await?;
            let selected: Vec<_> = entry.tools.iter().map(|t| t.name.clone()).collect();
            for name in &selected {
                if !names.insert(name.clone()) {
                    return Err(OpenSessionError::NativeToolNameCollision { name: name.clone() });
                }
            }
            let dropped = match &selection.allow {
                Allow::Names(allow) => allow
                    .iter()
                    .filter(|name| !selected.contains(name))
                    .cloned()
                    .collect(),
                Allow::All(_) => vec![],
            };
            registrations.push(Registration {
                module_id,
                preset: selection.preset.clone(),
                names: selected,
                dropped,
            });
            entries.push(entry);
        }
        Ok(Arc::new(Self {
            entries,
            registrations,
        }))
    }
    pub fn registrations(&self) -> &[Registration] {
        &self.registrations
    }
    pub fn held_calls(&self) -> Vec<cortexkit_role_llm_runner::run::HeldCall> {
        self.entries
            .iter()
            .flat_map(|entry| {
                entry
                    .held
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .values()
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .collect()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.iter().all(|e| e.tools.is_empty())
    }
    pub fn catalog(&self) -> Value {
        let mut catalog = empty_catalog();
        catalog["tools"] = json!(self.catalog_tools());
        catalog
    }
    fn catalog_tools(&self) -> Vec<Value> {
        let tools: Vec<_> = self
            .entries
            .iter()
            .flat_map(|entry| {
                entry.tools.iter().map(|tool| {
                    let mut tool = serde_json::to_value(tool).expect("catalog tool is JSON");
                    tool["module_id"] = json!(entry.module_id);
                    tool
                })
            })
            .collect();
        tools
    }
    pub fn deadline(&self, tool: &CatalogTool, args: &Value) -> u64 {
        OwnerLane::deadline(tool, args)
    }
    pub async fn execute(
        &self,
        runner: impl Into<NoticeTarget>,
        session: SessionHandle,
        name: &str,
        call_id: &str,
        args: Value,
    ) -> Outcome {
        self.execute_identified(
            runner,
            session,
            name,
            CallIdentity {
                tool_call_id: call_id,
                call_key: call_id,
                record: None,
            },
            args,
        )
        .await
    }
    pub(crate) async fn execute_identified(
        &self,
        runner: impl Into<NoticeTarget>,
        session: SessionHandle,
        name: &str,
        identity: CallIdentity<'_>,
        args: Value,
    ) -> Outcome {
        match self
            .entries
            .iter()
            .find(|e| e.tools.iter().any(|t| t.name == name))
        {
            Some(entry) => entry.execute(runner, session, name, identity, args).await,
            None => Outcome::ProviderError {
                code: "tool_not_selected".into(),
                message: "tool not selected at open".into(),
                detail: Value::Null,
            },
        }
    }
    pub async fn cancel(&self, call_id: &str) {
        for entry in &self.entries {
            entry.cancel(call_id).await;
        }
    }
    pub async fn close(&self) {
        for entry in &self.entries {
            entry.close().await;
        }
    }
}
impl OwnerLane {
    async fn held_request(
        &self,
        route: &Arc<dyn Route>,
        session: &SessionHandle,
        body: Value,
        budget: Duration,
    ) -> Result<Value, Outcome> {
        if !route.is_closed() {
            return route.request(body, budget).await;
        }
        // Provider restarts close their old routes. The late-result log belongs
        // to this module's authenticated identity and the same session scope,
        // not to a connection, so reopening never dispatches the tool again.
        let opened = self.open_for(session).await?;
        let result = opened.route.request(body, budget).await;
        opened.route.close().await;
        result
    }
    async fn await_held(
        &self,
        route: &Arc<dyn Route>,
        session: &SessionHandle,
        call_id: &str,
    ) -> Value {
        use cortexkit_role_tool_provider::late_results::{
            AckRequest, LateResultsReply, LateResultsRequest,
        };
        let checkpoint = format!(
            "native-held:{}:{}",
            self.module_id,
            self.scope.ledger_id().0
        );
        loop {
            let guard = self.intake.lock().await;
            let mut inbox = self
                .ledger
                .lock()
                .ok()
                .and_then(|ledger| {
                    ledger
                        .adapter_checkpoint::<HeldInbox>(&checkpoint, &session.id)
                        .ok()
                })
                .flatten()
                .unwrap_or_default();
            if let Some(result) = inbox.results.get(call_id) {
                self.held
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(call_id);
                return result.clone();
            }
            let budget = Duration::from_secs(5);
            let mut request = LateResultsRequest::new().with_limit(100);
            request.since = inbox.cursor.clone();
            let answer = self
                .held_request(
                    route,
                    session,
                    json!({"name":"late_results","arguments":request}),
                    budget,
                )
                .await;
            match answer {
                Ok(wire) => {
                    let wire = wire.get("result").unwrap_or(&wire);
                    if let Ok(reply) = serde_json::from_value::<LateResultsReply>(wire.clone()) {
                        for entry in &reply.entries {
                            let known = self.calls.lock().await.contains_key(&entry.call_key)
                                || inbox.results.contains_key(&entry.call_key);
                            let owner = match &self.scope.owner {
                                subc_protocol::Principal::Reserved { module_id } => {
                                    format!("reserved:{module_id}")
                                }
                                _ => String::new(),
                            };
                            if !known
                                || entry.custodian != format!("reserved:{}", crate::MODULE_ID)
                                || entry.owner != owner
                                || entry.scope_ref != self.scope.scope_ref
                                || entry.scope_epoch != self.scope.epoch
                                || entry.invocation_id.is_some()
                            {
                                // A page can also contain person-command results. Leave its
                                // acknowledgement to that consumer rather than erasing it.
                                inbox.mixed = true;
                                continue;
                            }
                            let key = [
                                self.module_id.clone(),
                                entry.custodian.clone(),
                                entry.call_key.clone(),
                                entry.event_id.clone(),
                            ];
                            if inbox.seen.insert(key) {
                                if let Some(result) = held_result(entry) {
                                    inbox
                                        .results
                                        .entry(entry.call_key.clone())
                                        .or_insert(result);
                                }
                            }
                        }
                        inbox.cursor = Some(reply.cursor.clone());
                        let saved = self.ledger.lock().ok().is_some_and(|mut ledger| {
                            ledger
                                .save_adapter_checkpoint(&checkpoint, &session.id, &inbox)
                                .is_ok()
                        });
                        if saved && !inbox.mixed {
                            let _ = self.held_request(route, session, json!({"name":"late_results.ack","arguments":AckRequest { through:reply.cursor }}), budget).await;
                        }
                        if saved && (reply.more || inbox.results.contains_key(call_id)) {
                            continue;
                        }
                    }
                }
                Err(Outcome::ProviderError { code, .. })
                    if code == "cursor_incarnation_changed" =>
                {
                    inbox.cursor = None;
                    if let Ok(mut ledger) = self.ledger.lock() {
                        let _ = ledger.save_adapter_checkpoint(&checkpoint, &session.id, &inbox);
                    }
                    continue;
                }
                _ => {}
            }
            drop(guard);
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    async fn freeze(
        context: OwnerContext,
        module_id: String,
        selection: &Selection,
        catalog: Arc<CatalogAnswer>,
    ) -> Result<Arc<Self>, OpenSessionError> {
        let unavailable = || OpenSessionError::NativeCatalogUnavailable {
            module_id: module_id.clone(),
        };
        let tools: Vec<_> = catalog
            .tools
            .iter()
            .filter(|tool| {
                // The entry takes every tool the module answered under its preset and
                // params, narrowed by the allow list.
                match &selection.allow {
                    Allow::Names(names) => names.contains(&tool.name),
                    Allow::All(_) => true,
                }
            })
            .cloned()
            .collect();
        let mut names = HashSet::new();
        for tool in &tools {
            if !names.insert(&tool.name)
                || tool.name.is_empty()
                || tool.description.is_none()
                || tool.input_schema["type"] != "object"
                || !tool.input_schema["properties"].is_object()
                || check_reply(tool).is_err()
                || SchemaPin::new(&tool.name, &tool.schema_digest, tool.semantics)
                    .encode()
                    .is_err()
            {
                return Err(unavailable());
            }
        }
        Ok(Arc::new(Self {
            tools,
            intake: Mutex::new(()),
            held: Default::default(),
            module_id,
            preset: selection.preset.clone(),
            provider: context.provider,
            ledger: context.ledger,
            route: Mutex::new(None),
            calls: context.calls,
            closed: context.closed,
            scope: context.scope,
            compaction: context.compaction,
        }))
    }

    /// Open a route to this module for `session`, bound as [`tool_bind`] says.
    async fn open_for(&self, session: &SessionHandle) -> Result<OpenedRoute, Outcome> {
        let bind = tool_bind(
            &self.module_id,
            &session.native_id.0,
            self.compaction.as_ref(),
        );
        self.provider
            .open(&self.module_id, Some(&bind), Some(&self.scope))
            .await
    }
    fn deadline(tool: &CatalogTool, args: &Value) -> u64 {
        // reply_deadline_ms takes the greater of its result and the fallback.
        // Pass zero for declared tools so a short deadline is not extended.
        reply_deadline_ms(
            tool.reply.as_ref(),
            args,
            if tool.reply.is_some() {
                0
            } else {
                UNDECLARED_REPLY_MS
            },
        )
    }
    async fn execution_route(
        &self,
        runner: NoticeTarget,
        session: SessionHandle,
    ) -> Result<Arc<dyn Route>, Outcome> {
        let mut slot = self.route.lock().await;
        if self.closed.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Outcome::Cancelled);
        }
        if let Some(route) = &*slot {
            if !route.is_closed() {
                return Ok(route.clone());
            }
        }
        let opened = self.open_for(&session).await?;
        let route = opened.route.clone();
        let mut pushes = opened.pushes;
        let scope = self.scope.ledger_id();
        let module_id = self.module_id.clone();
        tokio::spawn(async move {
            while let Some(push) = pushes.recv().await {
                if let Some(request) = notice_request(&module_id, &session, &scope, &push) {
                    // Ledger::accept checks the persisted provider/session/scope
                    // tuple, refusing a notice unless this session called the owner.
                    runner.submit(&session, request).await;
                }
            }
        });
        *slot = Some(route.clone());
        Ok(route)
    }
    pub async fn execute(
        &self,
        runner: impl Into<NoticeTarget>,
        session: SessionHandle,
        name: &str,
        identity: CallIdentity<'_>,
        args: Value,
    ) -> Outcome {
        let call_id = identity.call_key;
        let Some(tool) = self.tools.iter().find(|tool| tool.name == name) else {
            return Outcome::ProviderError {
                code: "tool_not_selected".into(),
                message: "tool not selected at open".into(),
                detail: Value::Null,
            };
        };
        let route = match self.execution_route(runner.into(), session.clone()).await {
            Ok(route) => route,
            Err(outcome) => return outcome,
        };
        let (tx, mut cancelled) = oneshot::channel();
        {
            let mut calls = self.calls.lock().await;
            if self.closed.load(std::sync::atomic::Ordering::Acquire) {
                return Outcome::Cancelled;
            }
            if calls.contains_key(call_id) {
                return Outcome::ProviderError {
                    code: "duplicate_call_id".into(),
                    message: "call already in flight".into(),
                    detail: Value::Null,
                };
            }
            calls.insert(call_id.into(), tx);
        }
        let recorded = self.ledger.lock().map_err(|_| ()).and_then(|mut ledger| {
            ledger
                .record_provider_call(
                    &ProviderId(self.module_id.clone()),
                    &session.id,
                    &self.scope.ledger_id(),
                )
                .map_err(|_| ())
        });
        let outcome = if recorded.is_err() {
            Outcome::Cancelled
        } else {
            let pin = SchemaPin::new(name, &tool.schema_digest, tool.semantics)
                .encode()
                .expect("validated frozen pin");
            let budget = Duration::from_millis(Self::deadline(tool, &args));
            if identity
                .record
                .is_some_and(|record| record(&self.module_id, &pin).is_err())
            {
                self.calls.lock().await.remove(call_id);
                return Outcome::Cancelled;
            }
            let mut body = json!({"name":name,"arguments":args,"tool_call_id":identity.tool_call_id,"call_key":call_id,"schema_pin":pin});
            if let Some(preset) = &self.preset {
                body["preset"] = json!(preset);
            }
            tokio::select! {
                _ = &mut cancelled => Outcome::Cancelled,
                result = tokio::time::timeout(budget, route.request(body, budget)) => match result {
                    Ok(Ok(result)) => {
                        let value = result.get("result").unwrap_or(&result);
                        if let Some(reason) = held_reason(tool, value) {
                            self.held.lock().unwrap_or_else(|p| p.into_inner()).insert(call_id.into(), cortexkit_role_llm_runner::run::HeldCall::new(call_id, name, &self.module_id, reason, crate::now().0));
                            tokio::select! {
                                _ = &mut cancelled => Outcome::Cancelled,
                                result = self.await_held(&route, &session, call_id) => Outcome::Completed { result },
                            }
                        } else {
                            Outcome::Completed { result }
                        }
                    },
                    Ok(Err(outcome)) => outcome,
                    Err(_) => Outcome::DeadlineExceeded,
                },
            }
        };
        self.held
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(call_id);
        self.calls.lock().await.remove(call_id);
        // A held call is measured on its late result, the payload the model sees.
        bounded(tool, outcome)
    }
    pub async fn cancel(&self, call_id: &str) {
        if let Some(tx) = self.calls.lock().await.remove(call_id) {
            let _ = tx.send(());
        }
    }
    pub async fn close(&self) {
        self.closed
            .store(true, std::sync::atomic::Ordering::Release);
        for (_, tx) in self.calls.lock().await.drain() {
            let _ = tx.send(());
        }
        if let Some(route) = self.route.lock().await.take() {
            route.close().await;
        }
    }
}

pub fn notice_request(
    module_id: &str,
    session: &SessionHandle,
    scope: &ScopeId,
    push: &Value,
) -> Option<DeliveryRequest> {
    let kind = push["type"].as_str()?;
    if !matches!(
        kind,
        "bash_completed" | "bash_long_running" | "bash_pattern_match"
    ) || push["session_id"].as_str()? != session.native_id.0
    {
        return None;
    }
    let task = push["task_id"].as_str()?;
    let key = match kind {
        "bash_long_running" => format!("{kind}:{task}:{}", push["elapsed_ms"]),
        "bash_pattern_match" => format!("{kind}:{task}:{}", push["watch_id"]),
        _ => format!("{kind}:{task}"),
    };
    Some(DeliveryRequest {
        delivery_id: DeliveryId(format!("{module_id}:{}:{key}", session.id.0)),
        session: session.id.clone(),
        class: DeliveryClass::Steer,
        origin: DeliveryOrigin::SystemNotice,
        text: format!("<system_notice provider=\"{module_id}\">{push}</system_notice>"),
        template: None,
        caller: DeliveryCaller::Provider {
            provider: ProviderId(module_id.into()),
            delivery_id: key,
            scope: scope.clone(),
        },
        hold_limit: None,
        model: None,
    })
}

#[cfg(test)]
mod held_tests;
#[cfg(test)]
pub(crate) mod tests;
