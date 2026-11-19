//! The vault relay: the auth plugins inside the hosts this module starts reach the vault
//! through the module, never on their own.
//!
//! Without the relay each auth plugin in the shared OpenCode 2 server (and in a Pi head)
//! is its own vault consumer, enrolled under its own name, so a person approves one
//! sign-in per plugin. With it the module is the only consumer, under its own principal
//! (`reserved:thalamus-harness`, which holds read on the `llm-provider` category):
//!
//! - [`vault`] calls Claustrum (`credential.list_scoped`, `credential.get_scoped`, scoped
//!   `credential.status`, `credential.report_auth_failure`, `credential.report_condition`,
//!   `credential.clear_condition`, `auth.watch_scoped`,
//!   `usage.report_scoped`) and insula's quota reads (`usage.get`, `usage.watch`) under
//!   the module's launch identity, and nothing else.
//! - [`share`] says which listed rows each plugin sees, by fields of the vault's own rows.
//! - [`server`] answers the plugins over a Unix domain socket (a named pipe on Windows)
//!   that only this user can open, and only with the token this start made. It passes
//!   the vault's replies through untouched, so every credential id, account id, record
//!   version and expiry a plugin reads is the vault's own.
//! - [`fanout`] holds one vault watch and one insula watch and hands their notices to
//!   every plugin that watches.
//!
//! The host side (`opencode2-plugin/thalamus/vault.ts`, `pi-extension/thalamus/head/vault.ts`)
//! reads the relay's address and token from its launch environment, removes both, and
//! installs `globalThis[Symbol.for("cortexkit.vault")]`, which gives each plugin a client
//! of common-auth's `ClaustrumScopedClient` shape.
//!
//! The relay runs only when the module configuration turns it on
//! ([`crate::config::VaultRelayConfig`]). Off, nothing here runs and hosts get the vault
//! settings the configuration names, as before. On, hosts get the relay's address, its
//! token and the hosted marker instead of any vault connection setting
//! ([`host_environment`]). A relay switched on that can't start leaves the module
//! serving, and hosts get the hosted marker alone ([`HostVault::Unavailable`]).

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

pub mod fanout;
pub mod server;
pub mod share;
pub mod vault;

#[cfg(all(test, target_os = "linux"))]
pub(crate) mod identity_tests;
#[cfg(test)]
pub(crate) mod real_tests;
#[cfg(test)]
pub(crate) mod stand_in;
#[cfg(test)]
mod tests;

pub use server::Relay;
pub use vault::{Live, Vault};

/// The variable that names the relay's socket (or pipe) to a host.
pub const ADDRESS_ENV: &str = "THALAMUS_VAULT_RELAY";
/// The variable that carries this start's relay token to a host.
pub const TOKEN_ENV: &str = "THALAMUS_VAULT_RELAY_TOKEN";
/// The marker that tells every auth plugin in a host that Thalamus hosts it, so it reads
/// the vault only through the relay and fails closed without it. Unlike the relay's
/// address and token it stays in the host's environment, so tools the host runs inherit
/// it: a nested OpenCode or Pi started from an agent's shell then fails closed too.
pub const HOSTED_MARKER: (&str, &str) = ("CORTEXKIT_VAULT_HOST", "thalamus");

/// The vault connection settings the relay replaces. A host the relay serves gets none
/// of them, whatever the configuration says: its plugins reach the vault only through
/// the relay. Any `SUBC_` variable (a daemon connection, such as antigravity-auth's
/// `SUBC_CONNECTION_FILE`) is dropped as well. Plugin state folders, such as
/// `OPENCODE_ANTIGRAVITY_AUTH_VAULT_DIR`, are not connection settings and are kept.
pub const VAULT_CONNECTION_SETTINGS: &[&str] = &[
    "CLAUSTRUM_SUBC_CONNECTION",
    "OPENCODE_ANTHROPIC_AUTH_CLAUSTRUM_CONNECTION_FILE",
    "OPENCODE_ANTHROPIC_AUTH_CLAUSTRUM_ENROLLMENT_FILE",
    "PI_ANTHROPIC_AUTH_CLAUSTRUM_CONNECTION_FILE",
    "PI_ANTHROPIC_AUTH_CLAUSTRUM_ENROLLMENT_FILE",
];

/// Whether `name` is a vault connection setting the relay replaces.
pub fn is_vault_connection(name: &str) -> bool {
    VAULT_CONNECTION_SETTINGS.contains(&name) || name.starts_with("SUBC_")
}

/// Where a host reaches the relay of this module start: what its launch environment
/// carries. The token is never printed.
#[derive(Clone, PartialEq, Eq)]
pub struct Launch {
    pub address: String,
    pub token: String,
}

impl std::fmt::Debug for Launch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Launch")
            .field("address", &self.address)
            .field("token", &"[redacted]")
            .finish()
    }
}

impl Launch {
    /// The variables a host launch sets for the relay: its address and its token.
    fn environment(&self) -> [(String, String); 2] {
        [
            (ADDRESS_ENV.to_owned(), self.address.clone()),
            (TOKEN_ENV.to_owned(), self.token.clone()),
        ]
    }
}

/// What a host launch carries about the vault while the relay is switched on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostVault {
    /// The relay of this module start, and the hosted marker.
    Relay(Launch),
    /// The relay is switched on but didn't start: the hosted marker alone. Every auth
    /// plugin that reads the vault through the relay then finds no accessor and refuses
    /// ("vault unavailable"), visibly, and never falls back to a vault connection or
    /// enrollment of its own.
    Unavailable,
}

impl HostVault {
    fn environment(&self) -> Vec<(String, String)> {
        let mut environment = vec![(HOSTED_MARKER.0.to_owned(), HOSTED_MARKER.1.to_owned())];
        if let Self::Relay(launch) = self {
            environment.extend(launch.environment());
        }
        environment
    }
}

/// The variables a host launch gives its plugins, from the ones the configuration names.
/// Without the relay switched on they are the configured ones, unchanged. With it, every
/// vault connection setting is dropped ([`is_vault_connection`]) and the hosted marker is
/// set, with the relay's address and token when it runs ([`HostVault`]), replacing any
/// configured value of the same name.
pub fn host_environment(
    configured: &BTreeMap<String, String>,
    vault: Option<&HostVault>,
) -> BTreeMap<String, String> {
    let Some(vault) = vault else {
        return configured.clone();
    };
    let dropped: Vec<&str> = configured
        .keys()
        .map(String::as_str)
        .filter(|name| is_vault_connection(name))
        .collect();
    if !dropped.is_empty() {
        tracing::info!(target: "vault_relay", dropped = ?dropped,
            "the host reaches the vault through the relay; the configured vault connection settings are not passed to it");
    }
    let mut environment: BTreeMap<String, String> = configured
        .iter()
        .filter(|(name, _)| {
            !is_vault_connection(name) && *name != ADDRESS_ENV && *name != TOKEN_ENV
        })
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();
    environment.extend(vault.environment());
    environment
}

/// The relay as a module start opened it, while the configuration switches it on.
pub struct Opened {
    /// The running relay; `None` when it didn't start.
    pub relay: Option<Relay>,
    /// What the hosts' launches carry.
    pub hosts: HostVault,
}

/// Start the relay when the module configuration in `root` turns it on, answering from
/// `vault`, and have the servers `opencode2` starts carry it. Off, nothing starts, the
/// host keeps the configured vault settings, and `None` is answered.
pub async fn open_for_hosts(
    root: &Path,
    vault: impl FnOnce() -> Arc<dyn Vault>,
    opencode2: Option<&crate::opencode2::Opencode2Host>,
    secrets: &crate::module_secrets::Secrets,
) -> Result<Option<Opened>, crate::Error> {
    let opened = open_configured(root, vault, secrets).await?;
    if let (Some(opened), Some(host)) = (&opened, opencode2) {
        host.set_vault_relay(opened.hosts.clone());
    }
    Ok(opened)
}

/// Start the relay when the module configuration in `root` turns it on, answering from
/// `vault`. Off, nothing starts and `None` is answered. A configuration that can't be read
/// stops the start, as the other sections of the file do. A relay that can't start
/// doesn't: the module goes on serving every host's sessions, the cause is logged, and the
/// hosts get the hosted marker without a relay ([`HostVault::Unavailable`]).
pub async fn open_configured(
    root: &Path,
    vault: impl FnOnce() -> Arc<dyn Vault>,
    secrets: &crate::module_secrets::Secrets,
) -> Result<Option<Opened>, crate::Error> {
    let config = crate::config::VaultRelayConfig::read(root)?;
    if !config.enabled {
        return Ok(None);
    }
    let token = server::start_token(root, secrets).await?;
    match Relay::start(root, vault(), token) {
        Ok(relay) => {
            tracing::info!(target: "vault_relay", address = %relay.launch().address,
                "the vault relay is serving the hosts' auth plugins");
            Ok(Some(Opened {
                hosts: HostVault::Relay(relay.launch()),
                relay: Some(relay),
            }))
        }
        Err(error) => {
            tracing::error!(target: "vault_relay", %error,
                "the vault relay is switched on but did not start; the hosts' auth plugins get no vault until a module start opens it");
            Ok(Some(Opened {
                relay: None,
                hosts: HostVault::Unavailable,
            }))
        }
    }
}
