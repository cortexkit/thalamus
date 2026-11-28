//! Per-server identities and the module tasks that follow their holders.

use super::*;
use crate::holder::{compat::Compat, record};
use std::{path::Path, sync::atomic::AtomicU64};

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ServerRole {
    Heads,
    Workers,
}

impl ServerRole {
    pub(super) fn holder_id(self) -> &'static str {
        match self {
            Self::Heads => held::HOST_ID,
            Self::Workers => held::WORKERS_HOST_ID,
        }
    }

    // The HostHandle id and the folder name are both persisted.
    pub(super) fn handle_id(self) -> &'static str {
        match self {
            Self::Heads => "opencode2-server",
            Self::Workers => "opencode2-worker-server",
        }
    }
}

pub(crate) fn expects_workers(root: &Path, config: &Config) -> bool {
    // Disabling placement must not orphan a previous workers holder or store.
    let workers = ServerRole::Workers;
    config.worker_server
        || may_exist(&root.join(workers.handle_id()))
        || may_exist(&record::record_path(
            &crate::holder::holders_dir(root),
            workers.holder_id(),
        ))
}

fn may_exist(path: &Path) -> bool {
    !std::fs::symlink_metadata(path).is_err_and(|err| err.kind() == std::io::ErrorKind::NotFound)
}

pub(crate) fn holder_of_session(
    harness: &str,
    content: Option<&crate::runner::store::harness_content::ContentLocator>,
    root: &Path,
) -> Option<&'static str> {
    let Some(crate::runner::store::harness_content::ContentLocator::Opencode2 { server, .. }) =
        content.filter(|_| harness == HARNESS)
    else {
        return None;
    };
    [ServerRole::Heads, ServerRole::Workers]
        .into_iter()
        .find(|role| server == root.join(role.handle_id()).to_string_lossy().as_ref())
        .map(ServerRole::holder_id)
}

impl Opencode2Host {
    pub(super) fn held_host(&self) -> crate::runner::held_ends::HeldHost {
        crate::runner::held_ends::HeldHost::Opencode2Server {
            holder_id: self.role.holder_id(),
            root: self.data_root.clone(),
        }
    }
}

/// The authority the module uses to reach both holders: its instance generation, holder
/// secrets, compatibility rules, vault relay and health. Each server keeps its own
/// attachment and readiness. A holder takes commands only from the module instance
/// with the newest generation, and sharing this one record gives both holders the same
/// generation, so neither still obeys an older module instance after the other moved on.
pub(super) struct Module {
    pub(super) generation: AtomicU64,
    pub(super) compat: Mutex<Arc<Compat>>,
    pub(super) secrets: Mutex<Option<crate::module_secrets::Secrets>>,
    pub(super) vault_relay: OnceLock<crate::vault_relay::HostVault>,
    pub(super) health: OnceLock<Arc<crate::health::Health>>,
    health_reasons: Mutex<HealthReasons>,
}

#[derive(Default)]
struct HealthReasons {
    heads: Option<String>,
    workers: Option<String>,
}

impl Module {
    pub(super) fn new(_root: &Path) -> Self {
        Self {
            // The module replaces this with its lease's epoch. It must exceed zero,
            // which is the generation a new holder starts from.
            generation: AtomicU64::new(1),
            compat: Mutex::new(Arc::new(Compat::this_build())),
            secrets: Mutex::new({
                #[cfg(test)]
                {
                    (!starts_without_a_vault(_root)).then(crate::module_secrets::Secrets::stand_in)
                }
                #[cfg(not(test))]
                {
                    None
                }
            }),
            vault_relay: OnceLock::new(),
            health: OnceLock::new(),
            health_reasons: Mutex::default(),
        }
    }

    pub(super) fn health_for(&self, role: ServerRole, reason: Option<String>) {
        let Some(health) = self.health.get() else {
            return;
        };
        let mut reasons = self.health_reasons.lock().unwrap();
        match role {
            ServerRole::Heads => reasons.heads = reason,
            ServerRole::Workers => reasons.workers = reason,
        }
        // The runner serves one harness. Keep its existing heads message unchanged and
        // name a worker failure without clearing it when the heads server recovers.
        let reason = match (&reasons.heads, &reasons.workers) {
            (Some(heads), Some(workers)) => Some(format!("{heads}; {workers}")),
            (heads, None) => heads.clone(),
            (None, workers) => workers.clone(),
        };
        health.host_for(HARNESS, reason);
    }
}

pub(super) struct RunningServer {
    pub(super) _endpoint: Arc<endpoint::Endpoint>,
    pub(super) _driver: Arc<driver::Driver>,
    _watcher: Watcher,
}

pub(super) async fn start(
    runner: &Arc<crate::runner::Runner>,
    host: &Arc<Opencode2Host>,
) -> RunningServer {
    // The plugin reaches this endpoint through this server's holder. Neither the
    // endpoint's session bindings nor the driver's event receiver are shared.
    let endpoint = endpoint::Endpoint::new(runner.clone(), host.clone());
    let _ = host.plugin.set(Arc::downgrade(&endpoint));
    let _ = host.this.set(Arc::downgrade(host));
    let driver = driver::Driver::start(host.clone(), Arc::downgrade(runner));
    let _ = host.driver.set(Arc::downgrade(&driver));
    let _ = host.runner.set(Arc::downgrade(runner));

    let live = runner.holds_live_session(HARNESS).and_then(|live| {
        if live {
            runner.holds_live_opencode2_session_on(&host.server_key())
        } else {
            Ok(false)
        }
    });
    if matches!(live, Ok(true)) {
        // A held plugin may ask before the runner has resumed its session. Tell it
        // to wait for recovery rather than letting it send an unmanaged request.
        runner.expect_recovery();
    }
    let recorded = host.holder_record();
    let start_fresh = match (host.role, live, recorded) {
        (ServerRole::Heads, Ok(live), record) if live || !matches!(record, Ok(None)) => {
            reach_on_start(host).await;
            if host.config.drain_max_minutes == 0 && host.maybe_replace_drained().await {
                let _ = host.start_server().await;
            }
            false
        }
        (ServerRole::Heads, Ok(_), _) => {
            // Routing needs the heads catalog to place the first session, but callers
            // can read describe while a fresh server starts.
            host.mark_known();
            true
        }
        (_, Err(error), _) => {
            tracing::warn!(target: "opencode2", %error, "could not tell whether OpenCode 2 sessions are recorded");
            false
        }
        (ServerRole::Workers, Ok(_), record) => {
            if !record.is_ok_and(|r| r.is_none_or(|r| record::absence(&r) == record::Absence::Gone))
            {
                if let Err(error) = host.client_for(ReachMode::Adopt).await {
                    tracing::warn!(target: "opencode2", %error, "the OpenCode 2 workers server could not be adopted");
                }
            }
            false
        }
    };
    let watch_host = Arc::downgrade(host);
    let watcher = Watcher(tokio::spawn(async move {
        if let Some(host) = watch_host.upgrade().filter(|_| start_fresh) {
            reach_on_start(&host).await;
        }
        watch(watch_host).await;
    }));
    RunningServer {
        _endpoint: endpoint,
        _driver: driver,
        _watcher: watcher,
    }
}

async fn reach_on_start(host: &Opencode2Host) {
    if let Err(error) = host.start_server().await {
        tracing::warn!(target: "opencode2", %error, "the OpenCode 2 server isn't reachable; reads of its sessions are refused until it is");
    }
}
