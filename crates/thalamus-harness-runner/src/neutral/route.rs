//! The route a runner opens to one session's provider: its compaction provider for
//! Setup, notices and rides (asking for a view right before a model request that
//! rewrites the prompt cache anyway or wouldn't fit), or a step-transform provider for
//! its hooks.
//!
//! Both contracts bind every call to one session: the route's binding names the
//! session's harness and id, the route opens under the session's scope (which gives the
//! provider the session's folder and project), and it declares the provider's role and
//! version (`compaction-provider` v2, `step-transform-provider` v2) so the provider
//! knows which contract it speaks. No request body names the session again.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crate::runner::daemon_upgrade::{transport_unavailable, Budget, Upgrade};
use async_trait::async_trait;
use cortexkit_role_compaction::wire::Refusal;
use subc_client_rs::{CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

use super::provider::{CallError, Route};

/// One daemon connection shared by every session's provider routes, opened on first
/// use; a failed connection is tried again on the next call.
pub struct Routes {
    connection_file: PathBuf,
    catalog: Arc<crate::native_tools::SubcProvider>,
    consumer: tokio::sync::OnceCell<Arc<SubcConsumer>>,
    upgrade: Arc<Upgrade>,
}

impl Routes {
    pub fn new(connection_file: PathBuf, upgrade: Arc<Upgrade>) -> Arc<Self> {
        Arc::new(Self {
            catalog: crate::native_tools::SubcProvider::with_upgrade(
                connection_file.clone(),
                upgrade.clone(),
            ),
            connection_file,
            consumer: tokio::sync::OnceCell::new(),
            upgrade,
        })
    }

    /// The route to `provider`, the session's compaction provider, for one session.
    pub fn session(
        self: &Arc<Self>,
        provider: &str,
        harness: &str,
        session: &str,
        scope: crate::management::SessionScope,
    ) -> ProviderRoute {
        self.with_role(
            provider,
            harness,
            session,
            scope,
            cortexkit_role_compaction::COMPACTION_ROLE,
        )
    }

    /// The route to step-transform `provider` for one session's hooks.
    pub fn hooks(
        self: &Arc<Self>,
        provider: &str,
        harness: &str,
        session: &str,
        scope: crate::management::SessionScope,
    ) -> ProviderRoute {
        self.with_role(
            provider,
            harness,
            session,
            scope,
            (cortexkit_role_step_transform_provider::ROLE, "v2"),
        )
    }

    fn with_role(
        self: &Arc<Self>,
        provider: &str,
        harness: &str,
        session: &str,
        scope: crate::management::SessionScope,
        role: (&str, &str),
    ) -> ProviderRoute {
        ProviderRoute {
            routes: self.clone(),
            provider: provider.to_owned(),
            binding: BindIdentity::new(harness, session),
            scope,
            role: (role.0.to_owned(), role.1.to_owned()),
        }
    }

    async fn consumer(&self) -> Result<Arc<SubcConsumer>, subc_client_rs::CallError> {
        self.consumer
            .get_or_try_init(|| async {
                let consumer = SubcConsumer::connect(
                    &self.connection_file,
                    subc_client_rs::ConsumerOptions::default(),
                )
                .await
                .map_err(|error| {
                    transport_unavailable(format!("daemon connect failed: {error}"))
                })?;
                Ok(Arc::new(consumer))
            })
            .await
            .cloned()
    }
}

/// The routes a runner opens to a session's providers. Tests script providers behind
/// this.
pub trait SessionRoutes: Send + Sync {
    /// The route to the session's compaction provider.
    fn compaction(
        &self,
        provider: &str,
        harness: &str,
        session: &str,
        scope: crate::management::SessionScope,
    ) -> Box<dyn Route>;
    /// The route to a step-transform provider, for the session's hooks.
    fn hooks(
        &self,
        provider: &str,
        harness: &str,
        session: &str,
        scope: crate::management::SessionScope,
    ) -> Box<dyn Route>;
}

impl SessionRoutes for Arc<Routes> {
    fn compaction(
        &self,
        provider: &str,
        harness: &str,
        session: &str,
        scope: crate::management::SessionScope,
    ) -> Box<dyn Route> {
        Box::new(Routes::session(self, provider, harness, session, scope))
    }
    fn hooks(
        &self,
        provider: &str,
        harness: &str,
        session: &str,
        scope: crate::management::SessionScope,
    ) -> Box<dyn Route> {
        Box::new(Routes::hooks(self, provider, harness, session, scope))
    }
}

/// A session's route to one of its providers.
pub struct ProviderRoute {
    routes: Arc<Routes>,
    provider: String,
    binding: BindIdentity,
    scope: crate::management::SessionScope,
    /// The role and version the route declares.
    role: (String, String),
}

impl ProviderRoute {
    async fn attempt(
        &self,
        body: Vec<u8>,
        deadline: Duration,
    ) -> Result<Vec<u8>, subc_client_rs::CallError> {
        let refused = crate::scope_epochs::open_refused_for_epoch;
        self.routes
            .upgrade
            .scopes
            .open(Some(&self.scope), refused, |scope| {
                let scope = scope.unwrap_or_else(|| self.scope.clone());
                self.attempt_under(scope, body.clone(), deadline)
            })
            .await
    }

    async fn attempt_under(
        &self,
        scope: crate::management::SessionScope,
        body: Vec<u8>,
        deadline: Duration,
    ) -> Result<Vec<u8>, subc_client_rs::CallError> {
        let options = CallOptions {
            timeout: deadline,
            scope: Some(scope.selector()),
            role_versions: Some(BTreeMap::from([self.role.clone()])),
            ..CallOptions::default()
        };
        let target = RouteTarget::ToolProvider {
            module_id: self.provider.clone(),
        };
        let consumer = self.routes.consumer().await?;
        consumer
            .call(target, self.binding.clone(), body, options)
            .await
    }

    async fn replay(
        &self,
        body: Vec<u8>,
        budget: Budget,
        idempotent: bool,
    ) -> Result<Vec<u8>, CallError> {
        self.routes
            .upgrade
            .replay(budget, idempotent, |remaining| {
                let attempt = self.attempt(body.clone(), remaining);
                async move {
                    tokio::time::timeout(remaining, attempt)
                        .await
                        .map_err(|error| {
                            subc_client_rs::CallError::OutcomeUnknown(Box::new(error))
                        })?
                }
            })
            .await
            .map_err(call_error)
    }
}

#[async_trait]
impl Route for ProviderRoute {
    async fn call(&self, body: Vec<u8>, deadline: Duration) -> Result<Vec<u8>, CallError> {
        let method = serde_json::from_slice::<serde_json::Value>(&body).ok();
        let method = method.as_ref().and_then(|body| body["method"].as_str());
        use cortexkit_role_compaction::ops::{COMPACTION_RIDE, COMPACTION_SETUP};
        let budget = if method == Some(COMPACTION_RIDE) {
            Budget::Until(tokio::time::Instant::now() + deadline)
        } else {
            Budget::Attempt(deadline)
        };
        // A lost notice is left to the durable outbox, in statement order.
        self.replay(
            body,
            budget,
            matches!(method, Some(COMPACTION_RIDE | COMPACTION_SETUP)),
        )
        .await
    }

    async fn hook_attempt(
        &self,
        body: Vec<u8>,
        budget: Duration,
    ) -> Result<Vec<u8>, subc_client_rs::CallError> {
        self.attempt(body, budget).await
    }

    /// Reads the watch-maintained daemon catalog, shared by this connection's sessions.
    async fn provides(&self, capability: &str) -> Result<bool, String> {
        use crate::native_tools::Provider as _;
        self.routes
            .catalog
            .modules_providing(capability)
            .await
            .map(|modules| modules.contains(&self.provider))
            .map_err(|outcome| format!("the daemon's catalog is unreadable: {outcome:?}"))
    }

    async fn provides_omitted_parts(&self) -> Result<bool, String> {
        let catalog = self
            .routes
            .catalog
            .catalog()
            .await
            .map_err(|outcome| format!("the daemon's catalog is unreadable: {outcome:?}"))?;
        let module = catalog["modules"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|module| module["module_id"].as_str() == Some(self.provider.as_str()));
        let provided = module.and_then(|module| module["capabilities"]["provides"].as_array());
        let provided: Vec<_> = provided
            .into_iter()
            .flatten()
            .filter_map(|value| value.as_str().map(str::to_owned))
            .collect();
        Ok(cortexkit_role_compaction::provides_omitted_parts(&provided))
    }
}

fn open_error(error: subc_client_rs::CallError) -> CallError {
    if let Some(body) = error.route_open_refusal() {
        return CallError::Unopened {
            code: body.code.clone(),
            detail: body.detail.clone().unwrap_or_default(),
        };
    }
    match error {
        subc_client_rs::CallError::Module(body) => CallError::Unopened {
            code: body.code,
            detail: body.detail.unwrap_or_default(),
        },
        other => CallError::DaemonUnavailable(other.to_string()),
    }
}

fn call_error(error: subc_client_rs::CallError) -> CallError {
    if error.route_open_refusal().is_some() {
        return open_error(error);
    }
    if crate::runner::daemon_upgrade::unavailable_before_send(&error)
        || matches!(&error, subc_client_rs::CallError::StaleRouteHandle(_))
        || (matches!(&error, subc_client_rs::CallError::NotSent(_))
            && error.never_forwarded() == Some(true))
    {
        return CallError::DaemonUnavailable(error.to_string());
    }
    match error {
        subc_client_rs::CallError::Module(body) => {
            CallError::Refused(Refusal::new(&body.code, body.message, body.detail))
        }
        // A dead route does not establish whether the request was delivered.
        // Keep the refusal's code and detail without replaying the request.
        subc_client_rs::CallError::RouteDead(body) => {
            CallError::Refused(Refusal::new(&body.code, body.message, body.detail))
        }
        other => CallError::Failed(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_an_unopened_route_preserves_a_daemon_refusal_as_absence() {
        let error = || {
            subc_client_rs::CallError::Module(subc_protocol::ErrorBody {
                code: "target_unavailable".into(),
                message: "not serving".into(),
                detail: Some(json!({"expected_back": false})),
            })
        };
        assert_eq!(
            open_error(error()),
            CallError::Unopened {
                code: "target_unavailable".into(),
                detail: json!({"expected_back": false}),
            }
        );
        assert!(matches!(call_error(error()), CallError::Refused(_)));
        let disconnected = || {
            subc_client_rs::CallError::OutcomeUnknown(Box::new(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "disconnected",
            )))
        };
        assert!(matches!(
            open_error(disconnected()),
            CallError::DaemonUnavailable(_)
        ));
        assert!(matches!(call_error(disconnected()), CallError::Failed(_)));
    }
}

#[cfg(test)]
#[path = "route/delivery_tests.rs"]
mod delivery_tests;
