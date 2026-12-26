//! Installed-module presence is independent of tool discovery and routing readiness.
use crate::runner::daemon_upgrade::Upgrade;
use std::{path::PathBuf, sync::Arc, time::Duration};
use subc_client_rs::SubcConsumer;
use tokio::{sync::watch, time::timeout};

const CATALOG_BUDGET: Duration = Duration::from_secs(5);
const RETRY_AFTER: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TrackerInstallation {
    Unknown,
    Installed,
    Absent,
}

type Listing = (u64, TrackerInstallation);

pub struct TrackerCatalog(watch::Receiver<Listing>);

impl TrackerCatalog {
    pub(super) fn channel() -> (watch::Sender<Listing>, Self) {
        let (source, catalog) = watch::channel((0, TrackerInstallation::Unknown));
        (source, Self(catalog))
    }

    pub(super) fn start(
        runtime: &tokio::runtime::Handle,
        connection: PathBuf,
        upgrade: Arc<Upgrade>,
    ) -> Self {
        let (source, catalog) = Self::channel();
        runtime.spawn(follow(connection, upgrade, source));
        catalog
    }

    pub(super) fn absent(&self, upgrade: &Upgrade) -> bool {
        let listing = self.0.borrow();
        listing.1 == TrackerInstallation::Absent
            && self.0.has_changed().is_ok()
            && !upgrade.cut_off(listing.0)
            && !upgrade.stopping()
    }
}

async fn follow(connection: PathBuf, upgrade: Arc<Upgrade>, source: watch::Sender<Listing>) {
    loop {
        let generation = upgrade.generation();
        let ready = tokio::select! {
            _ = source.closed() => return,
            ready = upgrade.ready() => ready,
        };
        if !ready {
            return;
        }
        if upgrade.cut_off(generation) {
            continue;
        }
        read_changes(&connection, &upgrade, generation, &source).await;
        tokio::select! {
            _ = source.closed() => return,
            _ = tokio::time::sleep(RETRY_AFTER) => {},
        }
    }
}

async fn read_changes(
    connection: &std::path::Path,
    upgrade: &Upgrade,
    generation: u64,
    source: &watch::Sender<Listing>,
) {
    let Ok(Ok(consumer)) = timeout(
        CATALOG_BUDGET,
        SubcConsumer::connect(connection, Default::default()),
    )
    .await
    else {
        return;
    };
    tokio::select! {
        _ = source.closed() => {},
        _ = upgrade.generation_ended(generation) => {},
        _ = list_on_change(&consumer, generation, source) => {},
    }
    source.send_replace((generation, TrackerInstallation::Unknown));
    let _ = timeout(CATALOG_BUDGET, consumer.close()).await;
}

const TRACKER: &str = "astrocyte";

/// What the daemon's list says of the Spending Tracker, which is `listed` there or not.
/// Records are deleted unread only where there is none, and a list without it says so only
/// once the daemon calls it `complete`: while the daemon reads its settings again, a module
/// can be missing for a moment.
fn installation(listed: bool, complete: Option<bool>) -> TrackerInstallation {
    match (listed, complete) {
        (true, _) => TrackerInstallation::Installed,
        (false, Some(true)) => TrackerInstallation::Absent,
        (false, _) => TrackerInstallation::Unknown,
    }
}

async fn list_on_change(consumer: &SubcConsumer, generation: u64, source: &watch::Sender<Listing>) {
    if let Ok(Ok(mut subscription)) = timeout(CATALOG_BUDGET, consumer.catalog_watch()).await {
        // The daemon pushes the initial generation as well as later changes. Never
        // continue using a previous absence while the new generation is unread.
        while let Ok(Some(_)) = subscription.next().await {
            source.send_replace((generation, TrackerInstallation::Unknown));
            let asked = consumer.catalog_snapshot(Some(TRACKER));
            let Ok(Ok(listing)) = timeout(CATALOG_BUDGET, asked).await else {
                break;
            };
            let listed = listing
                .modules
                .iter()
                .any(|entry| entry.module_id == TRACKER);
            let installation = installation(listed, listing.catalog_complete);
            source.send_replace((generation, installation));
        }
    }
}

#[cfg(test)]
mod tests;
