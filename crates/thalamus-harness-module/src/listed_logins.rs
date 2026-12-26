//! The vault's listing of logins, kept for a host whose model requests go through a gateway of
//! the module, to tell whether a login is left that the gateway would send with.

use std::{
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use crate::runner::{
    host::{ModelLogin, ModelUnavailable},
    Runner,
};
use cortexkit_claustrum_client::{CredentialResolver, ListedCredential, ScopedCredentialListing};
use tokio::time::Instant;

/// How long a kept listing with a login answers for the vault.
const CURRENT_FOR: Duration = Duration::from_secs(60);

pub(crate) struct ListedLogins {
    resolver: Arc<dyn CredentialResolver>,
    kept: Mutex<Option<Kept>>,
    runner: Weak<Runner>,
    /// Held while the vault is asked, so that questions which come meanwhile share the answer.
    asking: tokio::sync::Mutex<()>,
}

struct Kept {
    at: Instant,
    revision: u64,
    listing: Arc<ScopedCredentialListing>,
}

impl ListedLogins {
    pub(crate) fn new(resolver: Arc<dyn CredentialResolver>) -> Self {
        Self {
            resolver,
            kept: Mutex::default(),
            runner: Weak::new(),
            asking: tokio::sync::Mutex::default(),
        }
    }

    pub(crate) fn following(mut self, runner: &Arc<Runner>) -> Self {
        self.runner = Arc::downgrade(runner);
        self
    }

    fn revision(&self) -> u64 {
        self.runner
            .upgrade()
            .map_or(0, |runner| runner.account_availability_revision())
    }

    /// Why the vault has no active login matching `usable`, if it can say for sure.
    ///
    /// The kept listing answers when it is current and has a login. In every other case the
    /// vault is asked, because a login may have been removed or added since.
    pub(crate) async fn check(&self, usable: impl Fn(&ListedCredential) -> bool) -> ModelLogin {
        let has = |listing: &ScopedCredentialListing| {
            listing
                .credentials
                .iter()
                .any(|row| row.state == "active" && usable(row))
        };
        let current = self
            .kept_since(Instant::now().checked_sub(CURRENT_FOR))
            .is_some_and(|listing| has(&listing));
        if current {
            return ModelLogin::Available;
        }
        let Ok(Some(listing)) =
            tokio::time::timeout(crate::vault_relay::logins::LOOK_TIME, self.ask()).await
        else {
            return ModelLogin::Unverified;
        };
        if has(&listing) {
            return ModelLogin::Available;
        }
        if !listing.undecodable_credentials.is_empty() {
            return ModelLogin::Unverified;
        }
        ModelLogin::Unavailable(ended_sign_in(
            listing
                .credentials
                .iter()
                .filter(|row| row.state != "retired" && usable(row))
                .map(|row| (row.auth_method.as_deref(), row.email.as_deref())),
        ))
    }

    /// The kept listing, if it was answered after `since`.
    fn kept_since(&self, since: Option<Instant>) -> Option<Arc<ScopedCredentialListing>> {
        let kept = self.kept.lock().unwrap_or_else(|p| p.into_inner());
        kept.as_ref()
            .filter(|kept| {
                kept.revision == self.revision() && since.is_none_or(|since| kept.at >= since)
            })
            .map(|kept| kept.listing.clone())
    }

    async fn ask(&self) -> Option<Arc<ScopedCredentialListing>> {
        let asked = Instant::now();
        let _asking = self.asking.lock().await;
        if let Some(listing) = self.kept_since(Some(asked)) {
            return Some(listing);
        }
        let revision = self.revision();
        let listing = Arc::new(self.resolver.list_scoped().await.ok()?);
        if revision != self.revision() {
            return None;
        }
        let mut kept = self.kept.lock().unwrap_or_else(|p| p.into_inner());
        *kept = Some(Kept {
            at: Instant::now(),
            revision,
            listing: listing.clone(),
        });
        Some(listing)
    }
}

/// A label is useful only when one sign-in needs renewal. IDs are not labels.
pub(crate) fn ended_sign_in<'a>(
    rows: impl Iterator<Item = (Option<&'a str>, Option<&'a str>)>,
) -> ModelUnavailable {
    let mut sign_ins = rows.filter_map(|(method, email)| {
        matches!(method, Some("oauth" | "chatgpt" | "antigravity")).then_some(email)
    });
    match (sign_ins.next(), sign_ins.next()) {
        (None, _) => ModelUnavailable::NotSignedIn,
        (Some(email), more) => ModelUnavailable::SignInEnded {
            on: email
                .filter(|email| more.is_none() && (1..=120).contains(&email.chars().count()))
                .map(str::to_owned),
        },
    }
}

#[cfg(test)]
pub(crate) mod tests;
