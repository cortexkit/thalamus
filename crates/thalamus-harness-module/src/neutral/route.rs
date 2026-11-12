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

use async_trait::async_trait;
use cortexkit_role_compaction::wire::Refusal;
use subc_client_rs::{CallOptions, ConsumerIdentity, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

use super::provider::{CallError, Route};

/// One daemon connection shared by every session's provider routes, opened on first
/// use; a failed connection is tried again on the next call.
pub struct Routes {
    connection_file: PathBuf,
    /// The module identity the routes attest: the one the daemon admitted this process
    /// as.
    module_id: &'static str,
    consumer: tokio::sync::OnceCell<(Arc<SubcConsumer>, ConsumerIdentity)>,
}

impl Routes {
    pub fn new(connection_file: PathBuf, module_id: &'static str) -> Arc<Self> {
        Arc::new(Self {
            connection_file,
            module_id,
            consumer: tokio::sync::OnceCell::new(),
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

    async fn consumer(&self) -> Result<(Arc<SubcConsumer>, ConsumerIdentity), CallError> {
        self.consumer
            .get_or_try_init(|| async {
                let nonce = subc_os::launch_nonce()
                    .ok()
                    .flatten()
                    .ok_or_else(|| CallError::Failed("launch nonce unavailable".into()))?;
                let consumer = SubcConsumer::connect(
                    &self.connection_file,
                    subc_client_rs::ConsumerOptions::default(),
                )
                .await
                .map_err(|error| {
                    CallError::DaemonUnavailable(format!("daemon connect failed: {error}"))
                })?;
                Ok((
                    Arc::new(consumer),
                    ConsumerIdentity {
                        module_id: self.module_id.into(),
                        launch_nonce: nonce.value().into(),
                    },
                ))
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

#[async_trait]
impl Route for ProviderRoute {
    async fn call(&self, body: Vec<u8>, deadline: Duration) -> Result<Vec<u8>, CallError> {
        let (consumer, identity) = self.routes.consumer().await?;
        let options = CallOptions {
            timeout: deadline,
            consumer_identity: Some(identity),
            role_versions: Some(BTreeMap::from([self.role.clone()])),
            ..CallOptions::default()
        };
        let target = RouteTarget::ToolProvider {
            module_id: self.provider.clone(),
        };
        let route = consumer
            .open_route_scoped(
                target,
                self.binding.clone(),
                self.scope.selector(),
                options.clone(),
            )
            .await
            .map_err(open_error)?;
        // Two errors prove the provider never saw the request, so it can be asked again:
        // one the daemon client marks as never forwarded, and a handle the client had
        // already retired, which it rejects before writing any request bytes. An error
        // code alone proves nothing here: `request` on a route handle doesn't say whether
        // the daemon or the provider wrote an error frame, so a daemon refusal can't be
        // told from the provider's own. (The client's `call`, which opens the route
        // itself, does report that; this path doesn't use it yet.) Every other error
        // keeps the ordinary refusal or no-answer behaviour, because the provider may
        // already have acted on the request.
        consumer
            .request(&route, body, options)
            .await
            .map_err(call_error)
    }

    /// Reads the daemon's catalog (`catalog.list`) through the same connection file the
    /// routes use, as the tool providers' capability checks do.
    async fn provides(&self, capability: &str) -> Result<bool, String> {
        let catalog =
            crate::native_tools::SubcProvider::shared(self.routes.connection_file.clone());
        crate::native_tools::Provider::modules_providing(&*catalog, capability)
            .await
            .map(|modules| modules.contains(&self.provider))
            .map_err(|outcome| format!("the daemon's catalog is unreadable: {outcome:?}"))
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
    if matches!(&error, subc_client_rs::CallError::StaleRouteHandle(_))
        || (matches!(&error, subc_client_rs::CallError::NotSent(_))
            && error.never_forwarded() == Some(true))
    {
        return CallError::DaemonUnavailable(error.to_string());
    }
    match error {
        subc_client_rs::CallError::Module(body) => {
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
