//! The vault's listing of logins, kept for a host whose model requests go through a gateway of
//! the module, to tell whether a login is left that the gateway would send with.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use cortexkit_claustrum_client::{CredentialResolver, ListedCredential, ScopedCredentialListing};
use tokio::time::Instant;

/// How long a kept listing with a login answers for the vault.
const CURRENT_FOR: Duration = Duration::from_secs(60);

pub(crate) struct ListedLogins {
    resolver: Arc<dyn CredentialResolver>,
    kept: Mutex<Option<(Instant, Arc<ScopedCredentialListing>)>>,
    /// Held while the vault is asked, so that questions which come meanwhile share the answer.
    asking: tokio::sync::Mutex<()>,
}

impl ListedLogins {
    pub(crate) fn new(resolver: Arc<dyn CredentialResolver>) -> Self {
        Self {
            resolver,
            kept: Mutex::default(),
            asking: tokio::sync::Mutex::default(),
        }
    }

    /// Whether the vault holds no login that is `usable`. `false` when it doesn't say so in
    /// time, or lists one that can't be read.
    ///
    /// The kept listing answers when it is current and has a login. In every other case the
    /// vault is asked, because a login may have been removed or added since.
    pub(crate) async fn lack(&self, usable: impl Fn(&ListedCredential) -> bool) -> bool {
        let has = |listing: &ScopedCredentialListing| listing.credentials.iter().any(&usable);
        let current = self
            .kept_since(Instant::now().checked_sub(CURRENT_FOR))
            .is_some_and(|listing| has(&listing));
        if current {
            return false;
        }
        match tokio::time::timeout(crate::vault_relay::logins::LOOK_TIME, self.ask()).await {
            Ok(Some(listing)) => listing.undecodable_credentials.is_empty() && !has(&listing),
            _ => false,
        }
    }

    /// The kept listing, if it was answered after `since`.
    fn kept_since(&self, since: Option<Instant>) -> Option<Arc<ScopedCredentialListing>> {
        let kept = self.kept.lock().unwrap_or_else(|p| p.into_inner());
        kept.as_ref()
            .filter(|(at, _)| since.is_none_or(|since| *at >= since))
            .map(|(_, listing)| listing.clone())
    }

    async fn ask(&self) -> Option<Arc<ScopedCredentialListing>> {
        let asked = Instant::now();
        let _asking = self.asking.lock().await;
        if let Some(listing) = self.kept_since(Some(asked)) {
            return Some(listing);
        }
        let listing = Arc::new(self.resolver.list_scoped().await.ok()?);
        let mut kept = self.kept.lock().unwrap_or_else(|p| p.into_inner());
        *kept = Some((Instant::now(), listing.clone()));
        Some(listing)
    }
}

#[cfg(test)]
pub(crate) mod tests;
