//! Hears when a host's sign-in plugins get other logins, for a part of the module that acts on
//! them while no such plugin runs.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use super::fanout::Event;
use super::server::Shared;
use super::share::Plugin;
use super::HostedRelay;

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

impl HostedRelay {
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
