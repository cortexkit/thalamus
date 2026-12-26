//! Routes to provider modules for step-transform declarations and operations, shared
//! tool calls, and module-level queries such as Astrocyte's billing watermark. A
//! step-transform route uses the session's scope when one is available.
use async_trait::async_trait;
use serde::Serialize;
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
    /// The provider refused the request with `invalid_params`, or with a code the
    /// caller explicitly asked to interpret.
    Refused {
        code: String,
        message: String,
        detail: Option<Value>,
    },
}

/// A compaction route: under the session's scope when it has one, otherwise
/// module-level. Tests substitute this transport, not the response decoding, so
/// unknown answer names are exercised by the real decoder.
#[async_trait]
pub trait Transport: Send + Sync {
    async fn request(&self, body: Vec<u8>, budget: Duration) -> Result<Vec<u8>, Error>;

    /// Keep a module refusal the caller handles, without logging it as a failure.
    /// All other failures are handled as on a regular request.
    async fn request_with_refusal(
        &self,
        body: Vec<u8>,
        budget: Duration,
        _code: Option<&str>,
    ) -> Result<Vec<u8>, Error> {
        self.request(body, budget).await
    }

    /// Keep every refusal that the module itself answered, whatever its code: the caller
    /// tells the plan's owner why, or decides that asking again may help.
    async fn request_with_refusals(
        &self,
        body: Vec<u8>,
        budget: Duration,
    ) -> Result<Vec<u8>, Error> {
        self.request(body, budget).await
    }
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
        self.request_with_refusal(body, budget, None).await
    }

    async fn request_with_refusal(
        &self,
        body: Vec<u8>,
        budget: Duration,
        code: Option<&str>,
    ) -> Result<Vec<u8>, Error> {
        self.attempt(body, budget)
            .await
            .map_err(|error| failure(&self.provider, error, code))
    }

    async fn request_with_refusals(
        &self,
        body: Vec<u8>,
        budget: Duration,
    ) -> Result<Vec<u8>, Error> {
        self.attempt(body, budget)
            .await
            .map_err(|error| any_failure(&self.provider, error))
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
}

fn refused(body: &subc_protocol::ErrorBody) -> Error {
    Error::Refused {
        code: body.code.clone(),
        message: body.message.clone(),
        detail: body.detail.clone(),
    }
}

/// `error` for a caller that handles every refusal of the module's own. The service's
/// refusals arrive as other errors, so they stay failures of the route.
fn any_failure(provider: &str, error: subc_client_rs::CallError) -> Error {
    match &error {
        subc_client_rs::CallError::Module(body) => refused(body),
        _ => failure(provider, error, None),
    }
}

fn failure(provider: &str, error: subc_client_rs::CallError, code: Option<&str>) -> Error {
    // Apart from refusals the caller handles, only `invalid_params` is definitive.
    if let subc_client_rs::CallError::Module(body) = &error {
        let handled = code == Some(body.code.as_str());
        if handled || body.code == "invalid_params" {
            if !handled {
                tracing::warn!(target: "compaction", reason = "provider_refused", %provider, code = %body.code, refusal_message = %body.message, "a module refused the request");
            }
            return refused(body);
        }
    }
    // The model catalog and the billing reader are asked over these routes, too.
    if provider == "astrocyte" {
        tracing::info!(target: "runner", reason = "provider_call_failed", %provider, %error, "billing watermark provider call failed");
    } else {
        tracing::warn!(target: "compaction", reason = "provider_call_failed", %provider, %error, "a call to a module failed");
    }
    Error::Unavailable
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
    pub fn shared_tool_transport(self: &Arc<Self>, module: &str) -> Arc<dyn Transport> {
        Arc::new(LazyTransport {
            routes: self.clone(),
            provider: module.to_owned(),
            surface: Surface::Provider,
            scope: None,
            role: None,
        })
    }

    /// A route to `module`'s management surface, for module-level queries.
    pub fn management_transport(self: &Arc<Self>, module: &str) -> Arc<dyn Transport> {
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
    pub fn new(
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
/// Routes to step-transform providers, optionally under a session's scope. Tests
/// substitute scripted providers here.
pub trait ModuleRoutes: Send + Sync {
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
        self.request_with_refusal(body, budget, None).await
    }

    async fn request_with_refusal(
        &self,
        body: Vec<u8>,
        budget: Duration,
        code: Option<&str>,
    ) -> Result<Vec<u8>, Error> {
        self.replayed(body, budget)
            .await
            .map_err(|error| self.told(error, |provider, error| failure(provider, error, code)))
    }

    async fn request_with_refusals(
        &self,
        body: Vec<u8>,
        budget: Duration,
    ) -> Result<Vec<u8>, Error> {
        self.replayed(body, budget)
            .await
            .map_err(|error| self.told(error, any_failure))
    }
}

impl LazyTransport {
    /// Send `body`, and again within `budget` when the service was replaced meanwhile.
    async fn replayed(
        &self,
        body: Vec<u8>,
        budget: Duration,
    ) -> Result<Vec<u8>, subc_client_rs::CallError> {
        use crate::runner::daemon_upgrade::Budget;
        self.routes
            .upgrade
            .replay(Budget::Attempt(budget), true, |remaining| {
                let body = body.clone();
                async move {
                    let scopes = &self.routes.upgrade.scopes;
                    let refused = crate::scope_epochs::open_refused_for_epoch;
                    let sent = scopes.open(self.scope.as_ref(), refused, |scope| {
                        let body = body.clone();
                        async move {
                            let transport = self.transport(scope).await?;
                            transport.attempt(body, remaining).await
                        }
                    });
                    tokio::time::timeout(remaining, sent)
                        .await
                        .map_err(|error| {
                            subc_client_rs::CallError::OutcomeUnknown(Box::new(error))
                        })?
                }
            })
            .await
    }

    /// What a caller is told of `error`. Without a connection yet, there is no module to
    /// name in the log.
    fn told(
        &self,
        error: subc_client_rs::CallError,
        judge: impl FnOnce(&str, subc_client_rs::CallError) -> Error,
    ) -> Error {
        if self.routes.consumer.get().is_some() {
            judge(&self.provider, error)
        } else {
            Error::Unavailable
        }
    }

    async fn transport(
        &self,
        scope: Option<crate::management::SessionScope>,
    ) -> Result<SubcTransport, subc_client_rs::CallError> {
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
        let mut transport = SubcTransport::new(consumer.clone(), self.provider.clone(), scope);
        transport.surface = self.surface;
        transport.role = self.role;
        Ok(transport)
    }
}
impl Client {
    pub fn new(transport: Arc<dyn Transport>) -> Self {
        Self { transport }
    }

    /// Run an op on the provider's route. Its answer may come bare or as the role
    /// reply `{"result": answer}`. A refusal of the provider's keeps its code, message and
    /// detail.
    pub(crate) async fn step_transform<P: Serialize + Sync>(
        &self,
        method: &str,
        params: &P,
        budget: Duration,
    ) -> Result<Value, Error> {
        let body = serde_json::to_vec(&json!({"method": method, "params": params}))
            .map_err(|_| Error::Malformed)?;
        let sent = self.transport.request_with_refusals(body, budget);
        let bytes = tokio::time::timeout(budget, sent)
            .await
            .map_err(|_| Error::Unavailable)??;
        let answer: Value = serde_json::from_slice(&bytes).map_err(|_| Error::Malformed)?;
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

    #[test]
    fn only_a_matching_opt_in_module_refusal_is_kept_without_warning() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tracing_subscriber::{layer::Context, prelude::*, Layer};

        struct Warnings(Arc<AtomicUsize>);
        impl<S: tracing::Subscriber> Layer<S> for Warnings {
            fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
                if event.metadata().level() == &tracing::Level::WARN {
                    self.0.fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        let warnings = Arc::new(AtomicUsize::new(0));
        let subscriber = tracing_subscriber::registry().with(Warnings(warnings.clone()));
        let refusal = |code| {
            subc_client_rs::CallError::Module(subc_protocol::ErrorBody::new(code, "refused"))
        };
        let kept = |code: &str| Error::Refused {
            code: code.into(),
            message: "refused".into(),
            detail: None,
        };
        tracing::subscriber::with_default(subscriber, || {
            let handled = Some("no_coverage");
            assert_eq!(
                failure("provider", refusal("no_coverage"), handled),
                kept("no_coverage")
            );
            assert_eq!(warnings.load(Ordering::Relaxed), 0);

            assert_eq!(
                failure("provider", refusal("no_coverage"), None),
                Error::Unavailable
            );
            assert_eq!(
                failure("provider", refusal("different_code"), handled),
                Error::Unavailable
            );
            assert_eq!(
                failure("provider", refusal("invalid_params"), handled),
                kept("invalid_params")
            );
            let route_error = subc_client_rs::CallError::RouteDead(Box::new(
                subc_protocol::ErrorBody::new("no_coverage", "route died"),
            ));
            assert_eq!(
                failure("provider", route_error, handled),
                Error::Unavailable
            );
            assert_eq!(warnings.load(Ordering::Relaxed), 4);

            // A caller that handles every refusal gets the module's own, and no other error.
            assert_eq!(
                any_failure("provider", refusal("different_code")),
                kept("different_code")
            );
            assert_eq!(warnings.load(Ordering::Relaxed), 4);
            let route_error = subc_client_rs::CallError::RouteDead(Box::new(
                subc_protocol::ErrorBody::new("different_code", "route died"),
            ));
            assert_eq!(any_failure("provider", route_error), Error::Unavailable);
            assert_eq!(warnings.load(Ordering::Relaxed), 5);
        });
    }
}
