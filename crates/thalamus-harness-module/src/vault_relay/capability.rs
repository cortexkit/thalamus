use super::{share::Plugin, Launch};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::watch;

pub(crate) type Hash = [u8; 32];

pub(crate) fn hash(token: impl AsRef<[u8]>) -> Hash {
    Sha256::digest(token).into()
}

pub(crate) fn equal(a: &Hash, b: &Hash) -> bool {
    a.iter().zip(b).fold(0u8, |diff, (a, b)| diff | (a ^ b)) == 0
}

/// Only the token hash and plugin families are needed for authentication. The holder
/// secret's hash ties the saved grant to one incarnation of a reusable host id.
#[derive(Deserialize, Serialize)]
pub(crate) struct Saved {
    pub(crate) bearer: Hash,
    pub(crate) holder: Hash,
    pub(crate) plugins: Vec<Plugin>,
    /// A digest of what the host was told of the computer's proxy. It has nothing to do with the
    /// relay, but shares this value ([`crate::module_secrets::Secrets::started_with`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) proxy: Option<crate::proxy_change::Kept>,
}

pub(crate) struct Capability {
    bearer: Hash,
    plugins: Vec<Plugin>,
    revoked: watch::Sender<bool>,
}

impl Capability {
    pub(crate) fn revoke(&self) {
        self.revoked.send_replace(true);
    }
}

/// A connection does not own a grant. It keeps a receiver that wakes when the launch
/// revokes or drops its grant, including while a request or watch is in flight.
pub(super) struct Connection {
    pub(super) allowed: bool,
    revoked: watch::Receiver<bool>,
}

impl Connection {
    pub(super) async fn revoked(&mut self) {
        let _ = self.revoked.wait_for(|revoked| *revoked).await;
    }
}

#[derive(Clone, Default)]
pub(super) struct Registry(Arc<Mutex<Vec<Weak<Capability>>>>);

impl Registry {
    pub(super) fn authorize(&self, token: &str, plugin: Option<Plugin>) -> Option<Connection> {
        if token.len() != 64 {
            return None;
        }
        let bearer = hash(token);
        let entries = self.0.lock().unwrap_or_else(|p| p.into_inner());
        entries.iter().filter_map(Weak::upgrade).find_map(|grant| {
            if !equal(&grant.bearer, &bearer) {
                return None;
            }
            let revoked = grant.revoked.subscribe();
            let valid = !*revoked.borrow();
            valid.then(|| Connection {
                allowed: plugin.is_some_and(|plugin| grant.plugins.contains(&plugin)),
                revoked,
            })
        })
    }
}

/// The running relay's address and the registry where a new launch's grant is installed.
#[derive(Clone)]
pub struct HostedRelay {
    pub(super) address: String,
    pub(super) registry: Registry,
    pub(super) shared: Weak<super::server::Shared>,
}

impl std::fmt::Debug for HostedRelay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HostedRelay")
    }
}

impl HostedRelay {
    #[cfg(test)]
    pub(crate) fn stand_in() -> Self {
        Self {
            address: "test-relay".into(),
            registry: Registry::default(),
            shared: Weak::new(),
        }
    }

    /// The way to `shared`, for a part of the module that asks the relay itself.
    #[cfg(test)]
    pub(crate) fn over(shared: &Arc<super::server::Shared>) -> Self {
        Self {
            shared: Arc::downgrade(shared),
            ..Self::stand_in()
        }
    }

    /// Whether the vault holds nothing that `plugin` could sign in to `provider` with, by what
    /// it listed for the module within the last minute. `false` while that isn't known.
    pub(crate) fn has_no_login(&self, plugin: Plugin, provider: &str) -> bool {
        self.shared
            .upgrade()
            .is_some_and(|shared| shared.has_no_login(plugin, provider))
    }

    pub(crate) fn offer(&self, bearer: Hash, plugins: Vec<Plugin>) -> Arc<Capability> {
        let grant = Arc::new(Capability {
            bearer,
            plugins,
            revoked: watch::channel(false).0,
        });
        let mut entries = self.registry.0.lock().unwrap_or_else(|p| p.into_inner());
        entries.retain(|entry| entry.strong_count() != 0);
        entries.push(Arc::downgrade(&grant));
        grant
    }

    pub(crate) fn mint(&self) -> Launch {
        Launch {
            address: self.address.clone(),
            token: thalamus_holder::secret::random_hex(32),
        }
    }

    pub(crate) fn temporary(&self, plugins: Vec<Plugin>) -> (Launch, Arc<Capability>) {
        let launch = self.mint();
        let grant = self.offer(hash(&launch.token), plugins);
        (launch, grant)
    }
}
