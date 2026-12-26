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
//!   that only this user can open, and only with a launch's token and allowed plugin. It passes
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
//! Hosts get the relay's address, its token and a marker that tells plugins never to use
//! a direct vault connection. If the relay can't start, the module still serves and
//! passes only the marker until it opens. Hosts started without a grant get one at
//! their next launch, not by interrupting a running host.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

pub(crate) mod capability;
pub mod fanout;
pub(crate) mod logins;
#[cfg(unix)]
mod place;
pub mod server;
pub mod share;
pub mod vault;
#[cfg(windows)]
mod windows;

#[cfg(all(test, target_os = "linux"))]
pub(crate) mod identity_tests;
#[cfg(test)]
pub(crate) mod real_tests;
#[cfg(test)]
pub(crate) mod stand_in;
#[cfg(test)]
mod tests;

pub use capability::HostedRelay;
pub use server::Relay;
pub use vault::{Live, Vault};

/// The variable that names the relay's socket (or pipe) to a host.
pub const ADDRESS_ENV: &str = "THALAMUS_VAULT_RELAY";
/// The variable that carries a launch's relay token to a host.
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
        let mut launch = f.debug_struct("Launch");
        #[cfg(unix)]
        launch.field("address", &self.address);
        launch.field("token", &"[redacted]").finish()
    }
}

impl Launch {
    /// The variables a host launch sets for the relay: its address and its token.
    pub(crate) fn install(&self, environment: &mut BTreeMap<String, String>) {
        environment.extend([
            (ADDRESS_ENV.to_owned(), self.address.clone()),
            (TOKEN_ENV.to_owned(), self.token.clone()),
        ]);
    }
}

/// Whether a launch can get a relay capability while the relay is switched on.
#[derive(Clone, Debug)]
pub enum HostVault {
    Relay(HostedRelay),
    /// Future launches can get a capability once the relay opens.
    Opening(Arc<OnceLock<HostedRelay>>),
    /// The relay is switched on but didn't start: the hosted marker alone. Every auth
    /// plugin that reads the vault through the relay then finds no accessor and refuses
    /// ("vault unavailable"), visibly, and never falls back to a vault connection or
    /// enrollment of its own.
    Unavailable,
}

impl HostVault {
    pub(crate) fn relay(&self) -> Option<&HostedRelay> {
        match self {
            Self::Relay(relay) => Some(relay),
            Self::Opening(relay) => relay.get(),
            Self::Unavailable => None,
        }
    }
}

/// The variables a host launch gives its plugins, from the ones the configuration names.
/// Without the relay switched on they are the configured ones, unchanged. With it, every
/// vault connection setting is dropped ([`is_vault_connection`]) and the hosted marker is
/// set. Any configured relay address and token are dropped; the launcher installs the
/// real ones only after minting its own capability.
pub fn host_environment(
    configured: &BTreeMap<String, String>,
    vault: Option<&HostVault>,
) -> BTreeMap<String, String> {
    if vault.is_none() {
        return configured.clone();
    }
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
    environment.insert(HOSTED_MARKER.0.to_owned(), HOSTED_MARKER.1.to_owned());
    environment
}

/// The relay opened during a module start.
pub struct Opened {
    /// The running relay; `None` when it didn't start.
    pub relay: Option<Relay>,
    /// What the hosts' launches carry.
    pub hosts: HostVault,
    // The task keeps the recovered relay alive just as `relay` does for an immediate open.
    _retry: Option<Opening>,
    account_changes: Option<logins::AccountChanges>,
}

struct Opening(tokio::task::JoinHandle<Relay>);

impl Drop for Opening {
    fn drop(&mut self) {
        self.0.abort();
    }
}

const FIRST_OPEN_RETRY: Duration = Duration::from_secs(1);
const MAX_OPEN_RETRY: Duration = Duration::from_secs(60);

/// What health says of a relay that didn't open. A path that is too long is the one cause a
/// person can do something about; any other stands in the log.
fn shown(error: &crate::Error) -> String {
    #[cfg(unix)]
    if let Some(too_long) = error.downcast_ref::<place::TooLong>() {
        return format!("vault relay unavailable: {too_long}");
    }
    let _ = error;
    "vault relay unavailable; trying again in the background".into()
}

async fn start(root: &Path, vault: Arc<dyn Vault>) -> Result<Relay, crate::Error> {
    #[cfg(unix)]
    {
        Relay::start(root, vault)
    }
    #[cfg(windows)]
    {
        Relay::start_wait(root, vault).await
    }
}

fn offer(relay: &Relay, secrets: &crate::module_secrets::Secrets) -> HostedRelay {
    let hosted = relay.hosted();
    secrets.set_relay(hosted.clone());
    tracing::info!(target: "vault_relay", "the vault relay is serving the hosts' auth plugins");
    hosted
}

/// Open the relay and have the servers `opencode2` starts carry its launch environment.
pub async fn open_for_hosts(
    root: &Path,
    vault: impl FnOnce() -> Arc<dyn Vault>,
    opencode2: Option<&crate::opencode2::Opencode2Host>,
    secrets: &crate::module_secrets::Secrets,
    health: &Arc<crate::health::Health>,
) -> Opened {
    let vault = vault();
    let opened = match start(root, vault.clone()).await {
        Ok(relay) => Opened {
            hosts: HostVault::Relay(offer(&relay, secrets)),
            relay: Some(relay),
            _retry: None,
            account_changes: None,
        },
        Err(error) => {
            tracing::error!(target: "vault_relay", %error,
                "the vault relay couldn't open; hosts launched without it need another launch for vault access");
            health.vault_relay_unavailable(shown(&error));
            #[cfg(unix)]
            if error.is::<place::TooLong>() {
                let hosts = HostVault::Unavailable;
                if let Some(host) = opencode2 {
                    host.set_vault_relay(hosts.clone());
                }
                return Opened {
                    relay: None,
                    hosts,
                    _retry: None,
                    account_changes: None,
                };
            }
            let ready = Arc::new(OnceLock::new());
            let hosts = HostVault::Opening(ready.clone());
            let (root, secrets, health) = (root.to_owned(), secrets.clone(), Arc::clone(health));
            let retry = tokio::spawn(async move {
                let mut wait = FIRST_OPEN_RETRY;
                loop {
                    tokio::time::sleep(wait).await;
                    match start(&root, vault.clone()).await {
                        Ok(relay) => {
                            let _ = ready.set(offer(&relay, &secrets));
                            health.vault_relay_recovered();
                            return relay;
                        }
                        Err(error) => {
                            tracing::debug!(target: "vault_relay", %error, "the vault relay is still unavailable");
                            wait = (wait * 2).min(MAX_OPEN_RETRY);
                        }
                    }
                }
            });
            Opened {
                relay: None,
                hosts,
                _retry: Some(Opening(retry)),
                account_changes: None,
            }
        }
    };
    if let Some(host) = opencode2 {
        host.set_vault_relay(opened.hosts.clone());
    }
    opened
}
