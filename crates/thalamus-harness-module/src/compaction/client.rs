//! Routes to provider modules for the runner's calls that need no session route: a
//! step-transform provider's declarations (the hooks it serves for a preset, with their
//! time budgets), fetched when a plan is admitted, and Astrocyte's billing watermark,
//! the time up to which Astrocyte has read the worker sessions' model usage.
use async_trait::async_trait;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::{path::PathBuf, sync::Arc, time::Duration};
use subc_client_rs::{CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Unavailable,
    Malformed,
    Describe(Vec<String>),
    Invalid(String),
    /// The provider refused the request itself as invalid (`invalid_params`). Sending
    /// the same request again can't change that, so callers stop retrying it.
    Refused {
        code: String,
        message: String,
    },
}

/// A compaction route: under the session's scope when it has one, otherwise
/// module-level. Tests substitute this transport, not the response decoding, so
/// unknown answer names are exercised by the real decoder.
#[async_trait]
pub trait Transport: Send + Sync {
    async fn request(&self, body: Vec<u8>, budget: Duration) -> Result<Vec<u8>, Error>;
}

/// Which of a module's surfaces a route opens: a provider's role ops (compaction,
/// tools) or its management surface (a query such as Astrocyte's `watermark.get`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Surface {
    Provider,
    Management,
}

pub struct SubcTransport {
    consumer: Arc<SubcConsumer>,
    provider: String,
    surface: Surface,
    scope: Option<crate::management::SessionScope>,
    /// The role and version the route selects, which the provider checks at bind.
    role: Option<(&'static str, &'static str)>,
}

/// The route's binding names no project: a provider learns a hosted session's project
/// from the scope its route opens under, and the shared route has none.
fn shared_compaction_binding() -> BindIdentity {
    // Setup supplies the actual session. This module-level route is shared
    // across sessions, so it must not attest a different non-empty session.
    BindIdentity::new(super::RUNNER_BIND_HARNESS, "")
}
impl SubcTransport {
    pub fn new(
        consumer: Arc<SubcConsumer>,
        provider: String,
        scope: Option<crate::management::SessionScope>,
    ) -> Self {
        Self {
            consumer,
            provider,
            surface: Surface::Provider,
            scope,
            role: None,
        }
    }
}
#[async_trait]
impl Transport for SubcTransport {
    async fn request(&self, body: Vec<u8>, budget: Duration) -> Result<Vec<u8>, Error> {
        self.attempt(body, budget)
            .await
            .map_err(|error| self.failure(error))
    }
}

impl SubcTransport {
    async fn attempt(
        &self,
        body: Vec<u8>,
        budget: Duration,
    ) -> Result<Vec<u8>, subc_client_rs::CallError> {
        let target = match self.surface {
            Surface::Provider => RouteTarget::ToolProvider {
                module_id: self.provider.clone(),
            },
            Surface::Management => RouteTarget::ManagementSurface {
                module_id: self.provider.clone(),
            },
        };
        let binding = shared_compaction_binding();
        let options = CallOptions {
            timeout: budget,
            scope: self
                .scope
                .as_ref()
                .map(crate::management::SessionScope::selector),
            role_versions: self
                .role
                .map(|(role, version)| BTreeMap::from([(role.to_owned(), version.to_owned())])),
            ..CallOptions::default()
        };
        self.consumer.call(target, binding, body, options).await
    }

    fn failure(&self, error: subc_client_rs::CallError) -> Error {
        // A provider's own `invalid_params` is definitive. Everything else, the
        // daemon's failures and any other provider code included, reads as
        // unavailable and may be retried; the reason is kept in the log.
        if let subc_client_rs::CallError::Module(body) = &error {
            if body.code == "invalid_params" {
                tracing::warn!(target: "compaction", reason = "provider_refused", provider = %self.provider, code = %body.code, message = %body.message, "compaction provider refused the request");
                return Error::Refused {
                    code: body.code.clone(),
                    message: body.message.clone(),
                };
            }
        }
        if self.provider == "astrocyte" {
            tracing::info!(target: "runner", reason = "provider_call_failed", provider = %self.provider, error = %error, "billing watermark provider call failed");
        } else {
            tracing::warn!(target: "compaction", reason = "provider_call_failed", provider = %self.provider, error = %error, "compaction provider call failed");
        }
        Error::Unavailable
    }
}

pub struct Client {
    transport: Arc<dyn Transport>,
}

/// Provider routes over one lazily connected daemon consumer, shared by every
/// session. A failed connection is retried on the next call.
pub struct SubcRoutes {
    connection_file: PathBuf,
    consumer: tokio::sync::OnceCell<Arc<SubcConsumer>>,
    upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
}
impl SubcRoutes {
    /// An unscoped tool call to a module with no project-specific catalog.
    pub(crate) fn shared_tool_transport(self: &Arc<Self>, module: &str) -> Arc<dyn Transport> {
        Arc::new(LazyTransport {
            routes: self.clone(),
            provider: module.to_owned(),
            surface: Surface::Provider,
            scope: None,
            role: None,
        })
    }

    /// A route to `module`'s management surface, for module-level queries.
    pub(crate) fn management_transport(self: &Arc<Self>, module: &str) -> Arc<dyn Transport> {
        Arc::new(LazyTransport {
            routes: self.clone(),
            provider: module.to_owned(),
            surface: Surface::Management,
            scope: None,
            role: None,
        })
    }
    /// A step-transform provider's route for a session under `scope`, or the
    /// module-level route when there is none. It selects `step-transform-provider/v2`,
    /// which the provider checks when the route opens.
    pub(crate) fn client(
        self: &Arc<Self>,
        provider: &str,
        scope: Option<&crate::management::SessionScope>,
    ) -> Client {
        Client::new(Arc::new(LazyTransport {
            routes: self.clone(),
            provider: provider.to_owned(),
            surface: Surface::Provider,
            scope: scope.cloned(),
            role: Some((
                cortexkit_role_step_transform_provider::ROLE,
                cortexkit_role_step_transform_provider::VERSION,
            )),
        }))
    }
    pub(crate) fn new(
        connection_file: PathBuf,
        upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
    ) -> Arc<Self> {
        Arc::new(Self {
            connection_file,
            consumer: tokio::sync::OnceCell::new(),
            upgrade,
        })
    }
}
/// Module-level routes to provider modules, for calls that name no session: a
/// step-transform provider's declaration, fetched when a plan is admitted. Tests
/// script providers behind this.
pub(crate) trait ModuleRoutes: Send + Sync {
    fn client(&self, provider: &str, scope: Option<&crate::management::SessionScope>) -> Client;
}

impl ModuleRoutes for Arc<SubcRoutes> {
    fn client(&self, provider: &str, scope: Option<&crate::management::SessionScope>) -> Client {
        SubcRoutes::client(self, provider, scope)
    }
}

/// Connects on first use, so building a client never blocks.
struct LazyTransport {
    routes: Arc<SubcRoutes>,
    provider: String,
    surface: Surface,
    scope: Option<crate::management::SessionScope>,
    role: Option<(&'static str, &'static str)>,
}
#[async_trait]
impl Transport for LazyTransport {
    async fn request(&self, body: Vec<u8>, budget: Duration) -> Result<Vec<u8>, Error> {
        use crate::runner::daemon_upgrade::Budget;
        self.routes
            .upgrade
            .replay(Budget::Attempt(budget), true, |remaining| {
                let body = body.clone();
                async move {
                    tokio::time::timeout(remaining, async {
                        self.transport().await?.attempt(body, remaining).await
                    })
                    .await
                    .map_err(|error| subc_client_rs::CallError::OutcomeUnknown(Box::new(error)))?
                }
            })
            .await
            .map_err(|error| {
                if let Some(consumer) = self.routes.consumer.get() {
                    self.for_consumer(consumer.clone()).failure(error)
                } else {
                    Error::Unavailable
                }
            })
    }
}

impl LazyTransport {
    async fn transport(&self) -> Result<SubcTransport, subc_client_rs::CallError> {
        use crate::runner::daemon_upgrade::transport_unavailable;
        let consumer = self
            .routes
            .consumer
            .get_or_try_init(|| async {
                let consumer = SubcConsumer::connect(
                    &self.routes.connection_file,
                    subc_client_rs::ConsumerOptions::default(),
                )
                .await
                .map_err(|error| transport_unavailable(error.to_string()))?;
                Ok::<_, subc_client_rs::CallError>(Arc::new(consumer))
            })
            .await?;
        Ok(self.for_consumer(consumer.clone()))
    }

    fn for_consumer(&self, consumer: Arc<SubcConsumer>) -> SubcTransport {
        let mut transport = SubcTransport::new(consumer, self.provider.clone(), self.scope.clone());
        transport.surface = self.surface;
        transport.role = self.role;
        transport
    }
}
impl Client {
    pub fn new(transport: Arc<dyn Transport>) -> Self {
        Self { transport }
    }

    async fn call<P: Serialize + Sync, R: DeserializeOwned>(
        &self,
        method: &str,
        params: &P,
        budget: Duration,
    ) -> Result<R, Error> {
        let body = serde_json::to_vec(&json!({"method": method, "params": params}))
            .map_err(|_| Error::Malformed)?;
        let bytes = tokio::time::timeout(budget, self.transport.request(body, budget))
            .await
            .map_err(|_| Error::Unavailable)??;
        serde_json::from_slice(&bytes).map_err(|_| Error::Malformed)
    }

    /// A `step-transform-provider/v1` op on this provider's route. Its answer may come
    /// bare or as the role reply `{"result": answer}`.
    pub(crate) async fn step_transform<P: Serialize + Sync>(
        &self,
        method: &str,
        params: &P,
        budget: Duration,
    ) -> Result<Value, Error> {
        let answer: Value = self.call(method, params, budget).await?;
        Ok(match answer {
            Value::Object(mut object) if object.len() == 1 && object.contains_key("result") => {
                object.remove("result").unwrap_or(Value::Null)
            }
            other => other,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn the_shared_route_binds_no_session() {
        let binding = shared_compaction_binding();
        assert_eq!(binding.harness, "runner");
        assert!(binding.session.is_empty());
    }
}
