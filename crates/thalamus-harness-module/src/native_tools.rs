//! Frozen owner catalogs and the module-owned execution/Push route.
use crate::{management::SharedLedger, Error};
use async_trait::async_trait;
use cortexkit_role_tool_provider::{
    call::SchemaPin,
    catalog::{check_reply, reply_deadline_ms, CatalogAnswer, CatalogTool},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::HashSet, path::PathBuf, sync::Arc, time::Duration};
use subc_client_rs::ConsumerIdentity;
use thalamus_harness::{contract::*, ledger::*};
use thalamus_harness_opencode::runner::Runner;
use tokio::sync::{mpsc, oneshot, Mutex};

pub const OWNER: &str = "aft";
// Scoped AFT calls must name the same preset used to obtain their catalog.
// Core's future open policy can select a worker/reader preset instead.
pub const CATALOG_PRESET: &str = "head";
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
    fn unavailable() -> Self {
        Self::ProviderUnavailable {
            provider: OWNER.into(),
            message: format!("provider_unavailable: {OWNER}"),
        }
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
    async fn open(
        &self,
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
            root: absolute(&config.project_root)?,
        })))
    }
}
mod subc_route;
#[async_trait]
impl Provider for SubcProvider {
    async fn open(
        &self,
        session: Option<&str>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        if scope.is_none() {
            return Err(Outcome::SessionScopeMissing);
        }
        subc_route::open(
            &self.connection_file,
            &self.root,
            session,
            scope,
            module_identity().map_err(|_| Outcome::unavailable())?,
        )
        .await
    }
}

/// Core will supply the providers and tool names allowed for each agent here.
/// Until that session-open policy exists, enabling native tools selects every
/// tool in AFT's catalog, once, before the session definitions are frozen.
fn select_at_open(catalog: CatalogAnswer) -> Vec<CatalogTool> {
    catalog.tools
}

pub struct Lane {
    tools: Vec<CatalogTool>,
    provider: Arc<dyn Provider>,
    ledger: SharedLedger,
    route: Mutex<Option<Arc<dyn Route>>>,
    calls: Mutex<std::collections::HashMap<String, oneshot::Sender<()>>>,
    closed: std::sync::atomic::AtomicBool,
    scope: crate::management::SessionScope,
}
impl Lane {
    pub async fn freeze(
        provider: Arc<dyn Provider>,
        ledger: SharedLedger,
        scope: crate::management::SessionScope,
    ) -> Result<Arc<Self>, Outcome> {
        // List tools and immediately close this pre-launch route without executing
        // any session tool. Calls later bind a new route to the host's native ID.
        let opened = provider.open(None, Some(&scope)).await?;
        let answer = opened
            .route
            .request(
                json!({"name":"tool.catalog","arguments":{"preset":CATALOG_PRESET}}),
                Duration::from_millis(DISCOVERY_MS),
            )
            .await;
        opened.route.close().await;
        let catalog: CatalogAnswer =
            serde_json::from_value(answer?).map_err(|_| Outcome::unavailable())?;
        let tools = select_at_open(catalog);
        let mut names = HashSet::new();
        if tools.is_empty() {
            return Err(Outcome::unavailable());
        }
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
                return Err(Outcome::unavailable());
            }
        }
        Ok(Arc::new(Self {
            tools,
            provider,
            ledger,
            route: Mutex::new(None),
            calls: Mutex::new(Default::default()),
            closed: false.into(),
            scope,
        }))
    }
    pub fn catalog(&self) -> Value {
        json!({"owner":OWNER,"tools":self.tools,"fallback_ms":UNDECLARED_REPLY_MS,"relay_margin_ms":RELAY_MARGIN_MS})
    }
    pub fn deadline(&self, tool: &CatalogTool, args: &Value) -> u64 {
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
            .open(Some(&session.native_id.0), Some(&self.scope))
            .await?;
        let route = opened.route.clone();
        let mut pushes = opened.pushes;
        let scope = self.scope.ledger_id();
        tokio::spawn(async move {
            while let Some(push) = pushes.recv().await {
                if let Some(request) = notice_request(&session, &scope, &push) {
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
        runner: Runner,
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
        let route = match self.execution_route(runner, session.clone()).await {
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
                    &ProviderId(OWNER.into()),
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
            let budget = Duration::from_millis(self.deadline(tool, &args));
            let body = json!({"name":name,"arguments":args,"tool_call_id":call_id,"call_key":call_id,"schema_pin":pin,"preset":CATALOG_PRESET});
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
        delivery_id: DeliveryId(format!("aft:{}:{key}", session.id.0)),
        session: session.id.clone(),
        class: DeliveryClass::Steer,
        origin: DeliveryOrigin::SystemNotice,
        text: format!("<system_notice provider=\"aft\">{push}</system_notice>"),
        caller: DeliveryCaller::Provider {
            provider: ProviderId(OWNER.into()),
            delivery_id: key,
            scope: scope.clone(),
        },
        hold_limit: None,
    })
}

#[cfg(test)]
pub(crate) mod tests;
