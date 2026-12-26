//! What the module itself does with the logins of a host's sign-in plugins: it hears when they
//! get other ones, for a part that acts on them while no such plugin runs, and tells whether
//! any is left for a provider.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use super::fanout::Event;
use super::server::Shared;
use super::share::Plugin;
use super::HostedRelay;
use crate::runner::{host::ModelLogin, Runner};
use std::sync::Arc;

/// How long to wait before asking again after the vault's watch ended.
const REOPEN: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 30 });

/// The logins that some plugins may use, each with the providers it is for. A login that was
/// taken back isn't one. Its account's limits and its last refresh change nothing here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Logins(BTreeMap<String, BTreeSet<String>>);

/// What somebody who acts on the logins knows of them.
#[derive(Debug, Default)]
pub(crate) enum Known {
    /// Nobody asked yet: the next answer is where to compare from.
    #[default]
    NotAsked,
    /// The vault didn't say when it was asked: any answer is news.
    Unanswered,
    Are(Logins),
}

/// How long a message may wait for the vault to say whether a login is left for its model.
pub(crate) const LOOK_TIME: Duration = Duration::from_secs(2);

pub(super) struct AccountChanges(tokio::task::JoinHandle<()>);

impl Drop for AccountChanges {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl super::Opened {
    pub(crate) fn wake_account_waits(&mut self, runner: &Arc<Runner>) {
        let hosts = self.hosts.clone();
        let runner = Arc::downgrade(runner);
        self.account_changes = Some(AccountChanges(tokio::spawn(async move {
            loop {
                if runner.strong_count() == 0 || matches!(hosts, super::HostVault::Unavailable) {
                    return;
                }
                if let Some(shared) = hosts.relay().and_then(|relay| relay.shared.upgrade()) {
                    let mut watch = shared.watch_logins();
                    drop(shared);
                    while let Some(Event::Notice(_)) = watch.events.recv().await {
                        let Some(runner) = runner.upgrade() else {
                            return;
                        };
                        runner.account_availability_changed();
                    }
                }
                tokio::time::sleep(REOPEN).await;
            }
        })));
    }
}

impl HostedRelay {
    /// Why the vault has no active login that one of `plugins` could use for `provider`,
    /// a provider by its name in the host. `None` when the vault doesn't say so in time.
    ///
    /// The kept listing answers when it is current and has a login. In every other case the
    /// vault is asked, because a login may have been removed or added since. Questions that
    /// come while it is being asked share the answer.
    pub(crate) async fn check_login(&self, plugins: &[Plugin], provider: &str) -> ModelLogin {
        if plugins.is_empty() {
            return ModelLogin::Available;
        }
        let Some(shared) = self.shared.upgrade() else {
            return ModelLogin::Unverified;
        };
        if shared.has_current_login(plugins, provider) {
            return ModelLogin::Available;
        }
        let Ok(Ok(listing)) = tokio::time::timeout(LOOK_TIME, shared.read_listing()).await else {
            return ModelLogin::Unverified;
        };
        if listing.has_login(plugins, provider) {
            return ModelLogin::Available;
        }
        let Some(rows) = listing.rows.as_ref() else {
            return ModelLogin::Unverified;
        };
        if !listing.complete {
            return ModelLogin::IncompleteListing;
        }
        let rows = rows.iter().filter(|row| {
            plugins
                .iter()
                .any(|plugin| plugin.shares(row) && plugin.signs_in(row, provider))
        });
        ModelLogin::Unavailable(crate::listed_logins::ended_sign_in(rows.map(|row| {
            let email = row.email.as_ref().and_then(serde_json::Value::as_str);
            (row.auth_method.as_deref(), email)
        })))
    }

    /// The logins that `plugins` may use now, or `None` when the vault doesn't say.
    pub(crate) async fn logins(&self, plugins: &[Plugin]) -> Option<Logins> {
        read(&*self.shared.upgrade()?, plugins).await
    }

    /// Wait until `plugins` may use other logins than the `known` ones, and note the new ones
    /// there.
    pub(crate) async fn other_logins(&self, plugins: &[Plugin], known: &mut Known) {
        loop {
            let Some(shared) = self.shared.upgrade() else {
                // The relay closed, so no host gets a login through it any more.
                return std::future::pending().await;
            };
            let mut watch = shared.watch_logins();
            drop(shared);
            // The first look finds what changed before this watch was open.
            loop {
                if let Some(now) = self.logins(plugins).await {
                    let news = match known {
                        Known::NotAsked => false,
                        Known::Unanswered => true,
                        Known::Are(before) => *before != now,
                    };
                    *known = Known::Are(now);
                    if news {
                        return;
                    }
                }
                let Some(Event::Notice(_)) = watch.events.recv().await else {
                    break;
                };
            }
            drop(watch);
            tokio::time::sleep(REOPEN).await;
        }
    }
}

async fn read(shared: &Shared, plugins: &[Plugin]) -> Option<Logins> {
    let listing = shared.read_listing().await.ok()?;
    if !listing.complete {
        return None;
    }
    let rows = listing.rows.as_ref()?;
    let usable = rows.iter().filter(|row| {
        row.state.as_deref() != Some("retired") && plugins.iter().any(|plugin| plugin.shares(row))
    });
    Some(Logins(
        usable
            .map(|row| {
                (
                    row.id.clone(),
                    row.provider_ids.iter().cloned().collect::<BTreeSet<_>>(),
                )
            })
            .collect(),
    ))
}

#[cfg(test)]
mod tests;
