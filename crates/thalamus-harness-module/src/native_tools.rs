//! Frozen owner catalogs and the module-owned execution/Push route.
use crate::lanes::Runner;
use crate::{management::SharedLedger, Error};
use async_trait::async_trait;
use cortexkit_role_tool_provider::{
    call::SchemaPin,
    catalog::{check_reply, reply_deadline_ms, CatalogAnswer, CatalogRequest, CatalogTool},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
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
        module_id: crate::MODULE_ID.into(),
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
    pub capabilities: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<serde_json::Map<String, Value>>,
    #[serde(default)]
    pub allow: Allow,
    /// The provider module that owns this entry. When set, the entry is fetched from
    /// exactly that module: no capability discovery, and no fallback to discovery when
    /// the fetch fails. A fetch-plan item names its provider this way.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub module_id: Option<String>,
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
    CapabilityUnserved {
        capability: String,
    },
    CapabilityAmbiguous {
        capability: String,
        module_ids: Vec<String>,
    },
    EntrySpansProviders {
        module_ids: Vec<String>,
    },
    NativeCapabilitiesEmpty,
    NativePresetInvalid {
        module_id: String,
        preset: String,
    },
    NativeToolNameCollision {
        name: String,
    },
    NativeCatalogUnavailable {
        module_id: String,
    },
    NativeCatalogRefused {
        module_id: String,
        code: String,
    },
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

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct OpenFailure {
    #[serde(flatten)]
    pub refusal: OpenSessionError,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unreachable: Vec<String>,
}
impl OpenFailure {
    pub fn reply(&self) -> Value {
        let mut reply = self.refusal.reply();
        if !self.unreachable.is_empty() {
            reply["unreachable"] = json!(self.unreachable);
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
    fn for_root(&self, _root: &std::path::Path) -> Option<Arc<dyn Provider>> {
        None
    }
    async fn modules(&self) -> Result<Vec<String>, Outcome>;
    async fn open(
        &self,
        module_id: &str,
        session: Option<&str>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome>;
}

pub struct SubcProvider {
    connection_file: PathBuf,
    root: PathBuf,
}
impl SubcProvider {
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
            root: config
                .project_root
                .clone()
                .unwrap_or_else(|| PathBuf::from("/")),
        })))
    }
}
mod subc_route;
/// Build the route-open request sent to a tool provider.
#[doc(hidden)]
pub fn route_open_body(
    root: &std::path::Path,
    module_id: &str,
    native_session_id: Option<&str>,
    scope: Option<&crate::management::SessionScope>,
    identity: ConsumerIdentity,
) -> Result<Value, Outcome> {
    subc_route::open_body(root, module_id, native_session_id, scope, identity)
}
#[async_trait]
impl Provider for SubcProvider {
    fn for_root(&self, root: &std::path::Path) -> Option<Arc<dyn Provider>> {
        Some(Arc::new(Self {
            connection_file: self.connection_file.clone(),
            root: root.to_owned(),
        }))
    }
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        subc_route::modules(&self.connection_file).await
    }
    async fn open(
        &self,
        module_id: &str,
        session: Option<&str>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        if scope.is_none() {
            return Err(Outcome::SessionScopeMissing);
        }
        subc_route::open(
            &self.connection_file,
            &self.root,
            module_id,
            session,
            scope,
            module_identity().map_err(|_| Outcome::unavailable_for(module_id))?,
        )
        .await
    }
}

pub struct Lane {
    entries: Vec<Arc<OwnerLane>>,
    registrations: Vec<Registration>,
    unreachable: Vec<String>,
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
) -> Result<CatalogAnswer, OpenSessionError> {
    // Plan admission reports the catalog's refusal by name; legacy discovery
    // keeps its existing unavailable/refused distinction.
    fetch_catalog_inner(provider, module_id, scope, request, true).await
}

async fn fetch_catalog_inner(
    provider: &Arc<dyn Provider>,
    module_id: &str,
    scope: &crate::management::SessionScope,
    request: CatalogRequest,
    preserve_refusal: bool,
) -> Result<CatalogAnswer, OpenSessionError> {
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
    calls: Arc<Mutex<std::collections::HashMap<String, oneshot::Sender<()>>>>,
    closed: Arc<std::sync::atomic::AtomicBool>,
}
struct OwnerLane {
    tools: Vec<CatalogTool>,
    module_id: String,
    preset: Option<String>,
    provider: Arc<dyn Provider>,
    ledger: SharedLedger,
    route: Mutex<Option<Arc<dyn Route>>>,
    calls: Arc<Mutex<std::collections::HashMap<String, oneshot::Sender<()>>>>,
    closed: Arc<std::sync::atomic::AtomicBool>,
    scope: crate::management::SessionScope,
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
                        tools: entry.tools.clone(),
                        module_id: entry.module_id.clone(),
                        preset: entry.preset.clone(),
                        provider: entry.provider.clone(),
                        ledger: entry.ledger.clone(),
                        route: Mutex::new(None),
                        calls: calls.clone(),
                        closed: closed.clone(),
                        scope: scope.clone(),
                    })
                })
                .collect(),
            registrations: self.registrations.clone(),
            unreachable: self.unreachable.clone(),
        })
    }
    pub async fn freeze(
        provider: Arc<dyn Provider>,
        ledger: SharedLedger,
        scope: crate::management::SessionScope,
        selections: &[Selection],
    ) -> Result<Arc<Self>, OpenFailure> {
        let mut unreachable = Vec::new();
        Self::freeze_inner(provider, ledger, scope, selections, &mut unreachable)
            .await
            .map_err(|refusal| OpenFailure {
                refusal,
                unreachable,
            })
    }
    async fn freeze_inner(
        provider: Arc<dyn Provider>,
        ledger: SharedLedger,
        scope: crate::management::SessionScope,
        selections: &[Selection],
        unreachable: &mut Vec<String>,
    ) -> Result<Arc<Self>, OpenSessionError> {
        let mut entries = Vec::new();
        let mut registrations = Vec::new();
        let mut names = HashSet::new();
        let mut unreachable_providers = BTreeSet::new();
        let mut catalog_cache = HashMap::new();
        let calls = Arc::new(Mutex::new(Default::default()));
        let closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let owner_context = OwnerContext {
            provider: provider.clone(),
            ledger: ledger.clone(),
            scope: scope.clone(),
            calls: calls.clone(),
            closed: closed.clone(),
        };
        // An absent policy, or one whose every entry names its module, must not trigger
        // catalog discovery.
        let mut modules = if selections.iter().all(|s| s.module_id.is_some()) {
            Vec::new()
        } else {
            provider
                .modules()
                .await
                .map_err(|_| OpenSessionError::NativeCatalogUnavailable {
                    module_id: "daemon".into(),
                })?
        };
        modules.sort();
        modules.dedup();
        for selection in selections {
            let (module_id, catalog) = if let Some(module_id) = &selection.module_id {
                // A named module is fetched directly; its failure never falls back to
                // discovery.
                let catalog = cached_catalog(
                    &provider,
                    module_id,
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
                (module_id.clone(), catalog)
            } else {
                let mut providers = Vec::new();
                for module_id in &modules {
                    if module_id == crate::MODULE_ID {
                        continue;
                    }
                    let catalog = match cached_catalog(
                        &provider,
                        module_id,
                        &scope,
                        catalog_request(selection),
                        &mut catalog_cache,
                    )
                    .await
                    {
                        Ok(catalog) => catalog,
                        Err(OpenSessionError::ScopeNotCarrier) => {
                            // A route denied to this session cannot supply its tools or
                            // compete with a reachable provider for a capability tag.
                            unreachable_providers.insert(module_id.clone());
                            *unreachable = unreachable_providers.iter().cloned().collect();
                            continue;
                        }
                        Err(error) => return Err(error),
                    };
                    let tags: HashSet<_> = catalog
                        .tools
                        .iter()
                        .flat_map(|t| t.capabilities.iter().cloned())
                        .collect();
                    providers.push((module_id.clone(), tags));
                }
                if selection.capabilities.is_empty() {
                    return Err(OpenSessionError::NativeCapabilitiesEmpty);
                }
                let mut owners = std::collections::BTreeSet::new();
                for capability in &selection.capabilities {
                    let matches: Vec<_> = providers
                        .iter()
                        .filter(|(_, tags)| tags.contains(capability))
                        .map(|(id, _)| id.clone())
                        .collect();
                    match matches.as_slice() {
                        [] => {
                            return Err(OpenSessionError::CapabilityUnserved {
                                capability: capability.clone(),
                            })
                        }
                        [owner] => {
                            owners.insert(owner.clone());
                        }
                        _ => {
                            return Err(OpenSessionError::CapabilityAmbiguous {
                                capability: capability.clone(),
                                module_ids: matches,
                            })
                        }
                    }
                }
                if owners.len() != 1 {
                    return Err(OpenSessionError::EntrySpansProviders {
                        module_ids: owners.into_iter().collect(),
                    });
                }
                let module_id = owners
                    .into_iter()
                    .next()
                    .expect("nonempty capabilities resolved");
                let catalog = cached_catalog(
                    &provider,
                    &module_id,
                    &scope,
                    catalog_request(selection),
                    &mut catalog_cache,
                )
                .await?;
                (module_id, catalog)
            };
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
            unreachable: unreachable.clone(),
        }))
    }
    pub fn registrations(&self) -> &[Registration] {
        &self.registrations
    }
    pub fn unreachable(&self) -> &[String] {
        &self.unreachable
    }
    pub fn is_empty(&self) -> bool {
        self.entries.iter().all(|e| e.tools.is_empty())
    }
    pub fn catalog(&self) -> Value {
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
        json!({"tools":tools,"fallback_ms":UNDECLARED_REPLY_MS,"relay_margin_ms":RELAY_MARGIN_MS})
    }
    pub fn deadline(&self, tool: &CatalogTool, args: &Value) -> u64 {
        OwnerLane::deadline(tool, args)
    }
    pub async fn execute(
        &self,
        runner: impl Into<Runner>,
        session: SessionHandle,
        name: &str,
        call_id: &str,
        args: Value,
    ) -> Outcome {
        match self
            .entries
            .iter()
            .find(|e| e.tools.iter().any(|t| t.name == name))
        {
            Some(entry) => entry.execute(runner, session, name, call_id, args).await,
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
                // A module-named entry takes every tool the module answered under its preset
                // and params; a capability-selected entry takes only the tagged tools.
                (selection.module_id.is_some()
                    || tool
                        .capabilities
                        .iter()
                        .any(|tag| selection.capabilities.contains(tag)))
                    && match &selection.allow {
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
            module_id,
            preset: selection.preset.clone(),
            provider: context.provider,
            ledger: context.ledger,
            route: Mutex::new(None),
            calls: context.calls,
            closed: context.closed,
            scope: context.scope,
        }))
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
        runner: Runner,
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
        let opened = self
            .provider
            .open(
                &self.module_id,
                Some(&session.native_id.0),
                Some(&self.scope),
            )
            .await?;
        let route = opened.route.clone();
        let mut pushes = opened.pushes;
        let scope = self.scope.ledger_id();
        let module_id = self.module_id.clone();
        tokio::spawn(async move {
            while let Some(push) = pushes.recv().await {
                if let Some(request) = notice_request(&module_id, &session, &scope, &push) {
                    // Ledger::accept checks the persisted provider/session/scope
                    // tuple, refusing a notice unless this session called the owner.
                    let _ = runner.submit(&session, request).await;
                }
            }
        });
        *slot = Some(route.clone());
        Ok(route)
    }
    pub async fn execute(
        &self,
        runner: impl Into<Runner>,
        session: SessionHandle,
        name: &str,
        call_id: &str,
        args: Value,
    ) -> Outcome {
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
        let (tx, cancelled) = oneshot::channel();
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
            let mut body = json!({"name":name,"arguments":args,"tool_call_id":call_id,"call_key":call_id,"schema_pin":pin});
            if let Some(preset) = &self.preset {
                body["preset"] = json!(preset);
            }
            tokio::select! {
                _ = cancelled => Outcome::Cancelled,
                result = tokio::time::timeout(budget, route.request(body, budget)) => match result {
                    Ok(Ok(result)) => Outcome::Completed { result },
                    Ok(Err(outcome)) => outcome,
                    Err(_) => Outcome::DeadlineExceeded,
                },
            }
        };
        self.calls.lock().await.remove(call_id);
        outcome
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
        caller: DeliveryCaller::Provider {
            provider: ProviderId(module_id.into()),
            delivery_id: key,
            scope: scope.clone(),
        },
        hold_limit: None,
    })
}

#[cfg(test)]
pub(crate) mod tests;
