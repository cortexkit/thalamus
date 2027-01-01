//! Per-server identities and the module tasks that follow their holders.

use super::*;
use crate::holder_launch::compat::Compat;
use std::{path::Path, sync::atomic::AtomicU64};
use thalamus_holder::record;

#[cfg(test)]
mod tests;

pub(crate) fn expects_workers(root: &Path, config: &Config) -> bool {
    // Disabling placement must not orphan a previous workers holder or store.
    let workers = ServerRole::Workers;
    config.worker_server
        || may_exist(&root.join(workers.handle_id()))
        || may_exist(&record::record_path(
            &thalamus_holder::holders_dir(root),
            workers.holder_id(),
        ))
}

fn may_exist(path: &Path) -> bool {
    !std::fs::symlink_metadata(path).is_err_and(|err| err.kind() == std::io::ErrorKind::NotFound)
}

impl Opencode2Host {
    pub(crate) fn scenario_copy_locator(&self, session: &str) -> Option<ContentLocator> {
        // Old copies already imply heads; only workers copies need a stored locator.
        (self.role == ServerRole::Workers).then(|| ContentLocator::Opencode2 {
            session: session.to_owned(),
            server: self.server_key(),
        })
    }

    pub(super) fn check_worker_billing(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<(), crate::runner::host::HandoverError> {
        use crate::runner::host::HandoverError;
        if self.role != ServerRole::Workers {
            return Ok(());
        }
        let Some(runner) = self.runner.get().and_then(std::sync::Weak::upgrade) else {
            return Ok(());
        };
        let reference = self
            .attached
            .lock()
            .unwrap()
            .get(key)
            .filter(|attached| &attached.session == session)
            .map(|attached| attached.reference.clone())
            .ok_or(HandoverError::Adapter(DeliverError::SessionGone))?;
        // A recovered send can reach handover without doing its original publication.
        if runner.billing_allows_worker_delivery(&reference, &session.0) {
            Ok(())
        } else {
            Err(HandoverError::HostNotReady)
        }
    }

    pub(super) fn uses_split_endpoints(&self) -> bool {
        self.role == ServerRole::Workers || self.workers.is_some()
    }

    pub(super) fn owns_content(&self, content: Option<&ContentLocator>) -> bool {
        match content {
            Some(ContentLocator::Opencode2 { server, .. }) => {
                self.state_dir.to_string_lossy() == server.as_str()
            }
            _ => self.role == ServerRole::Heads,
        }
    }

    pub(super) fn alternate_server(
        &self,
        key: &str,
    ) -> Result<Option<&WorkerServer>, crate::Error> {
        if self.state_dir.to_string_lossy() == key {
            return Ok(None);
        }
        self.workers
            .as_ref()
            .filter(|workers| workers.server.state_dir.to_string_lossy() == key)
            .map(Some)
            .ok_or_else(|| format!("no OpenCode 2 server registered for {key:?}").into())
    }

    pub(crate) fn server_for_content(
        &self,
        content: Option<&ContentLocator>,
    ) -> Result<&Self, crate::Error> {
        Ok(match content {
            Some(ContentLocator::Opencode2 { server, .. }) => self
                .alternate_server(server)?
                .map_or(self, |workers| workers.server.as_ref()),
            _ => self,
        })
    }

    /// Whether `server`, which a chat's record names, is a server folder of this module. Its
    /// server may still be switched off.
    pub(super) fn names_our_server(&self, server: &str) -> bool {
        let server = std::path::Path::new(server);
        server.starts_with(&self.data_root)
            || std::fs::canonicalize(&self.data_root).is_ok_and(|root| server.starts_with(root))
    }

    /// The server of this module that plays the part `server` played in the module that wrote
    /// a chat's record: the one for agents' chats, or the one for all others. Without a server
    /// of their own here, the others go to the one for agents, as new ones do.
    pub(super) fn same_server_here(&self, server: &str) -> Result<String, (String, String)> {
        if self.names_our_server(server) && self.alternate_server(server).is_ok() {
            return Ok(server.to_owned());
        }
        let missing = |why: &str| ("agent_stream_host_unavailable".to_owned(), why.to_owned());
        let part = std::path::Path::new(server).file_name();
        let is = |role: ServerRole| part.is_some_and(|name| name == role.handle_id());
        if is(ServerRole::Workers) {
            let workers = self.workers.as_ref();
            return Ok(
                workers.map_or_else(|| self.server_key(), |workers| workers.server.server_key())
            );
        }
        if is(ServerRole::Heads) {
            return Ok(self.server_key());
        }
        Err(missing("the chat's record names no OpenCode server"))
    }

    /// Attach the chat for as long as its messages are read from the server.
    pub(super) async fn take_in_history(
        &self,
        reference: &str,
        session: &crate::runner::SessionRecord,
        native: &str,
    ) -> Result<(), crate::Error> {
        // The driver reads through a client that is already there.
        drop(self.client().await.map_err(|error| error.to_string())?);
        let id = SessionId(native.to_owned());
        let attached = self.session(&session.key).as_ref() == Some(&id);
        if !attached {
            self.attach_session(
                &session.key,
                Attached {
                    session: id.clone(),
                    reference: reference.to_owned(),
                    directory: session.project_root.clone(),
                },
                true,
            );
        }
        let taken = self.bring_in(native).await;
        if !attached {
            self.detach(&session.key, &id).await;
        }
        taken.map(drop)
    }

    pub(super) fn launch_server(
        &self,
        server: Option<&str>,
        native_id: Option<&NativeSessionId>,
        stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<&Self, Value> {
        if let Some(key) = server {
            return self
                .alternate_server(key)
                .map(|alternate| alternate.map_or(self, |workers| workers.server.as_ref()))
                .map_err(|error| refusal("host_unavailable", error));
        }
        // `harness.host_start` supplies a native id. It always opens on heads,
        // regardless of the stamp. Only first sends use the stamp for placement.
        if self.config.worker_server
            && native_id.is_none()
            && stamp.is_some_and(|stamp| stamp.kind != subc_protocol::scope::ScopeKind::Head)
        {
            return self
                .workers
                .as_ref()
                .map(|workers| workers.server.as_ref())
                .ok_or_else(|| {
                    refusal("host_unavailable", "the workers server is not registered")
                });
        }
        Ok(self)
    }

    pub(super) fn launch_native_id(
        native_id: Option<&NativeSessionId>,
        open_id: &uuid::Uuid,
    ) -> NativeSessionId {
        // A head keeps the id its owner chose; any other session gets an id derived
        // from its launch so a retried launch finds the same session.
        native_id
            .cloned()
            .unwrap_or_else(|| NativeSessionId(session_id(open_id)))
    }

    pub(super) async fn launch_session(
        &self,
        key: &str,
        launch: &Launch,
    ) -> Result<Launched, Value> {
        let client = self.client().await?;
        let native = Self::launch_native_id(launch.native_id.as_ref(), &launch.open_id);
        let existing = client
            .session(&native.0)
            .await
            .map_err(|error| refusal("host_unavailable", error))?;
        // The launch names the model as the fleet does. A session whose next prompt names no
        // model keeps the one set here, so it has to be the server's own name for it.
        let model = launch
            .model
            .clone()
            .map(crate::runner::provider_names::native_by_id);
        let model = model_ref(model.as_ref(), launch.variant.as_deref());
        let created = existing.is_none();
        match existing {
            None => {
                canonicalize_project_root(&launch.project_root)?;
                client
                    .create_session(&native.0, &launch.project_root, model)
                    .await
                    .map_err(|error| refusal("host_unavailable", error))?;
            }
            // A session the server already holds (a head moved in from another OpenCode)
            // keeps the agent and model it ran under there. The sealed server has only its
            // default agent, and refuses every prompt under any other one, so the session
            // is put on that agent and on the launch's model, as a new session would be.
            Some(info) => {
                if info["agent"] != DEFAULT_AGENT {
                    client
                        .switch_agent(&native.0, DEFAULT_AGENT)
                        .await
                        .map_err(|error| refusal("host_unavailable", error))?;
                }
                if let Some(model) = model.filter(|model| !same_model(&info["model"], model)) {
                    client
                        .switch_model(&native.0, model)
                        .await
                        .map_err(|error| refusal("host_unavailable", error))?;
                }
            }
        }
        let needs_catch_up = self.attach_session(
            key,
            Attached {
                session: SessionId(native.0.clone()),
                reference: launch.session_ref.clone(),
                directory: launch.project_root.clone(),
            },
            created,
        );
        // Recovery can reattach the session after the holder's first catch-up. Queue
        // its normal driver pass without waiting for any host I/O here.
        if needs_catch_up {
            if let Some(driver) = self.driver.get().and_then(std::sync::Weak::upgrade) {
                driver.wake(&native.0);
            }
        }
        Ok(Launched {
            session: SessionHandle {
                id: SessionId(native.0.clone()),
                native_id: native.clone(),
                host: HostHandle {
                    id: HostId(self.role.handle_id().into()),
                    harness: HarnessIdentity::Opencode2,
                },
            },
            registrations: Vec::new(),
            model: launch.model.clone(),
            content: Some(ContentLocator::Opencode2 {
                session: native.0,
                server: self.server_key(),
            }),
            created,
            private_host_paths: None,
            commit: Default::default(),
        })
    }

    pub(super) async fn check_admission_model(&self, launch: &Launch) -> Result<(), Value> {
        if let Some(model) = &launch.model {
            // The heads catalog advertises models for routing, but a provider
            // can fail to load on just one server. Refuse before creating a session.
            let _ = self.client().await?;
            match self.listed_limits(model, &launch.project_root).await {
                Ok(Some(_)) => {}
                Ok(None) => return Err(json!({"error": "unsupported_model"})),
                Err(crate::runner::host::ModelsUnknown::LaunchRefused(refusal)) => {
                    return Err(refusal);
                }
                Err(crate::runner::host::ModelsUnknown::Unavailable) => {
                    return Err(json!({"error": "models_unknown"}));
                }
            }
        }
        Ok(())
    }

    pub(super) fn held_host(&self) -> crate::runner::held_ends::HeldHost {
        crate::runner::held_ends::HeldHost::Opencode2Server {
            holder_id: self.role.holder_id(),
            root: self.data_root.clone(),
        }
    }
}

pub(super) struct WorkerServer {
    pub(super) server: Arc<Opencode2Host>,
    pub(super) adapter: Arc<dyn Host>,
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
    /// The providers that the running key plugin serves, once a server's models were listed.
    pub(super) keys: Mutex<Option<crate::runner::key_providers::KeyProviders>>,
    pub(super) health: OnceLock<Arc<crate::health::Health>>,
    health_reasons: Mutex<HealthReasons>,
    pub(super) installed: installed::follow::State,
    pub(super) proxy: Arc<crate::proxy_change::Changes>,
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
            keys: Mutex::default(),
            health: OnceLock::new(),
            health_reasons: Mutex::default(),
            installed: Default::default(),
            proxy: Default::default(),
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
        health.host_for(
            HARNESS,
            reason,
            crate::causes::HarnessCause::ProgramNotReady {
                program: Some(crate::causes::Thing("opencode")),
            },
        );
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
    host.register_worker();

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
    // Whether a process of an earlier instance can still be there. Only then is there one to
    // adopt, or an end to find out about, before anybody else may act.
    let may_run = !matches!(&recorded, Ok(record) if record.as_ref().is_none_or(|record| {
        record::absence(record) == record::Absence::Gone
    }));
    let start_fresh = match (host.role, live, recorded) {
        (ServerRole::Heads, Ok(_), _) if may_run => {
            reach_on_start(host).await;
            let replaced = host.config.drain_max_minutes == 0 && host.maybe_replace_drained().await;
            if replaced {
                runner.host_starting(host.held_host());
            }
            replaced
        }
        (ServerRole::Heads, Ok(live), record) => {
            // A new server takes many seconds to start, and only the chats on it need it: they
            // wait for it, and every other chat goes on. Routing needs the heads catalog to
            // place the first session, but callers can read describe meanwhile.
            if live || !matches!(record, Ok(None)) {
                runner.host_starting(host.held_host());
            } else {
                host.mark_known();
            }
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
    let waiting = Arc::downgrade(runner);
    let watcher = Watcher(tokio::spawn(async move {
        if let Some(host) = watch_host.upgrade().filter(|_| start_fresh) {
            let started = tokio::time::Instant::now();
            // It also ends the runs of the server before, which the sessions wait for.
            reach_on_start(&host).await;
            if let Some(runner) = waiting.upgrade() {
                runner.host_started(&host.held_host());
            }
            crate::wire::log_startup_phase("opencode_server", started);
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
        if !machine_config::is_refusal(&error) && !NoProgram::is_launch_reply(&error) {
            tracing::warn!(target: "opencode2", %error, "the OpenCode 2 server isn't reachable; reads of its sessions are refused until it is");
        }
    }
}
