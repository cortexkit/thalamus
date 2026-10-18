//! Opt-in credential clients. Nothing here is installed by the module's default
//! startup path. Before using them, the proxy must check that a harness module
//! authenticated by the daemon registered the launch token and Claude Code's
//! session ID. Otherwise a client could claim another launch's credential binding.

use std::{
    path::PathBuf,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use thalamus_core::upstream_credential::{Clock, CredentialError};

#[path = "upstream_credential/gateway.rs"]
pub mod gateway;
#[path = "upstream_credential/policy.rs"]
pub mod policy;
#[path = "upstream_credential/routing.rs"]
pub mod routing;
#[path = "upstream_credential/vault.rs"]
pub mod vault;
#[path = "upstream_credential/wire.rs"]
pub mod wire;

pub struct WallClock;
impl Clock for WallClock {
    fn now_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(u64::MAX as u128) as u64
    }
}

/// Constructed only from the supervising process's identity, never a request or
/// registration payload. An absent nonce refuses access instead of opening a
/// route as an ordinary, unauthenticated module consumer.
#[derive(Clone)]
pub struct AttestedIdentity {
    pub module_id: String,
    pub(crate) nonce: String,
}
impl AttestedIdentity {
    pub fn from_environment() -> Result<Self, CredentialError> {
        let module_id =
            std::env::var("SUBC_MODULE_ID").map_err(|_| CredentialError::Unavailable)?;
        let nonce = subc_os::launch_nonce()
            .map_err(|_| CredentialError::Unavailable)?
            .ok_or(CredentialError::Unavailable)?
            .value()
            .to_owned();
        if module_id != "thalamus" || nonce.trim().is_empty() {
            return Err(CredentialError::Unavailable);
        }
        Ok(Self { module_id, nonce })
    }
}
impl std::fmt::Debug for AttestedIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AttestedIdentity")
            .field("module_id", &self.module_id)
            .finish_non_exhaustive()
    }
}

pub struct ClientConfig {
    pub connection_file: PathBuf,
    pub project_root: PathBuf,
    pub binding_file: PathBuf,
    /// Paid keys are a separate pool, never a fallback for exhausted subscriptions.
    pub allow_anthropic_platform: bool,
    pub header_timeout_ms: u64,
}

pub struct CredentialClients {
    pub vault: Arc<vault::VaultClient>,
    pub routing: Arc<routing::RoutingClient>,
    pub codex: Arc<policy::CodexClient>,
    renewal: tokio::task::JoinHandle<()>,
}

impl CredentialClients {
    /// Construction alone does not replace credentials in proxy requests.
    /// Claustrum and routing authenticate this process with the supervisor's
    /// module ID and launch nonce, never a caller-supplied access capability.
    pub async fn connect(config: ClientConfig) -> Result<Self, CredentialError> {
        let identity = AttestedIdentity::from_environment()?;
        let clock: Arc<dyn Clock> = Arc::new(WallClock);
        let resolver =
            cortexkit_claustrum_client::ClaustrumCredentialResolver::with_live_consumer_identity(
                config.connection_file.clone(),
                config.project_root.clone(),
                identity.module_id.clone(),
            );
        let listing = routing::LiveRoutingTransport::connect_for(
            &config.connection_file,
            config.project_root.clone(),
            identity.clone(),
            "claustrum",
            "codex",
        )
        .await?;
        let vault = Arc::new(
            vault::VaultClient::new(
                Arc::new(resolver),
                clock.clone(),
                config.allow_anthropic_platform,
                config.header_timeout_ms,
            )
            .with_codex_listing(Arc::new(listing)),
        );
        let transport = routing::LiveRoutingTransport::connect(
            &config.connection_file,
            config.project_root,
            identity,
        )
        .await?;
        let routing = Arc::new(routing::RoutingClient::new(
            Arc::new(transport),
            vault.clone(),
            clock.clone(),
            config.binding_file,
        )?);
        let renewal = vault.start_renewal();
        let codex = Arc::new(policy::CodexClient::new(
            vault.clone(),
            routing.clone(),
            clock,
            config.header_timeout_ms,
        ));
        Ok(Self {
            vault,
            routing,
            codex,
            renewal,
        })
    }
}

impl Drop for CredentialClients {
    fn drop(&mut self) {
        self.renewal.abort();
    }
}
