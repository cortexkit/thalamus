//! The route a runner opens to one session's compaction provider, for Setup, notices
//! and rides.
//!
//! The compaction contract binds every call to one session: the route's binding names
//! the session's harness and id, the route opens under the session's scope (which gives
//! the provider the session's folder and project), and it declares the
//! `compaction-provider` role at v2 so the provider knows which contract it speaks. No
//! request body names the session again.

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

    /// The route to `provider` for one session.
    pub fn session(
        self: &Arc<Self>,
        provider: &str,
        harness: &str,
        session: &str,
        scope: crate::management::SessionScope,
    ) -> ProviderRoute {
        ProviderRoute {
            routes: self.clone(),
            provider: provider.to_owned(),
            binding: BindIdentity::new(harness, session),
            scope,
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
                .map_err(|error| CallError::Failed(format!("daemon connect failed: {error}")))?;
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

/// A session's route to its compaction provider.
pub struct ProviderRoute {
    routes: Arc<Routes>,
    provider: String,
    binding: BindIdentity,
    scope: crate::management::SessionScope,
}

#[async_trait]
impl Route for ProviderRoute {
    async fn call(&self, body: Vec<u8>, deadline: Duration) -> Result<Vec<u8>, CallError> {
        let (consumer, identity) = self.routes.consumer().await?;
        let options = CallOptions {
            timeout: deadline,
            consumer_identity: Some(identity),
            role_versions: Some(BTreeMap::from([(
                cortexkit_role_compaction::COMPACTION_ROLE.0.to_owned(),
                cortexkit_role_compaction::COMPACTION_ROLE.1.to_owned(),
            )])),
            ..CallOptions::default()
        };
        let target = RouteTarget::ToolProvider {
            module_id: self.provider.clone(),
        };
        let reply = match consumer
            .open_route_scoped(
                target,
                self.binding.clone(),
                self.scope.selector(),
                options.clone(),
            )
            .await
        {
            Ok(route) => consumer.request(&route, body, options).await,
            Err(error) => Err(error),
        };
        reply.map_err(|error| match error {
            subc_client_rs::CallError::Module(body) => {
                CallError::Refused(Refusal::new(&body.code, body.message, body.detail))
            }
            other => CallError::Failed(other.to_string()),
        })
    }
}
