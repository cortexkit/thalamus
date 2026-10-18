//! Pi's private process is owned by the same session slot as the OpenCode hosts.
use crate::{bridge::Launch, lanes, management::OpenModel, Error};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use thalamus_harness::contract::*;
use thalamus_harness_opencode::host::MagicContextLaunch;
use thalamus_harness_opencode::runner as oc;
use thalamus_harness_pi::{host, runner};

pub const NATIVE_TOOLS_UNAVAILABLE: &str = "pi_native_tools_adapter_unavailable";

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub executable: PathBuf,
    pub node: PathBuf,
    pub extension: PathBuf,
    /// Parent directory for fresh launch HOME, agent state and temporary directories;
    /// none of these may reuse the operator's agent directory.
    pub agent_dir_root: PathBuf,
    pub provider: String,
    pub model: String,
    pub models: Value,
    #[serde(default)]
    pub retry: Option<Value>,
    /// Magic Context for bridged Pi sessions, off unless enabled. Every Magic Context call
    /// travels through the module's MC relay, so the lane refuses to start without it.
    #[serde(default)]
    pub mc_lane: McLane,
}

/// Where the Pi extension finds Magic Context. The project root is the session's own, so
/// it is not configured here. `host_runner` names the built `host-runner.js` export of
/// `@cortexkit/pi-magic-context` at the pinned revision; the extension imports nothing else.
#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct McLane {
    pub enabled: bool,
    pub host_runner: Option<PathBuf>,
    pub connection_file: Option<PathBuf>,
    pub storage_dir: Option<PathBuf>,
    pub config_path: Option<PathBuf>,
}

impl McLane {
    /// Refuses module start when the lane is on but the MC relay is off, or a path is missing
    /// or relative. The OpenCode 1 Magic Context lane refuses the same way.
    pub fn check(&self, relay_enabled: bool) -> Result<(), Error> {
        if !self.enabled {
            return Ok(());
        }
        if !relay_enabled {
            return Err("mc_lane_requires_relay".into());
        }
        for path in [
            &self.host_runner,
            &self.connection_file,
            &self.storage_dir,
            &self.config_path,
        ] {
            if !path.as_ref().is_some_and(|path| path.is_absolute()) {
                return Err("Pi mc_lane paths must be set and absolute".into());
            }
        }
        Ok(())
    }
    /// The launch binding for one session, or `None` while the lane is off.
    pub fn launch(&self, project_root: &Path) -> Result<Option<MagicContextLaunch>, Error> {
        if !self.enabled {
            return Ok(None);
        }
        let path = |value: &Option<PathBuf>| -> Result<PathBuf, Error> {
            value
                .clone()
                .filter(|path| path.is_absolute())
                .ok_or_else(|| "Pi mc_lane paths must be set and absolute".into())
        };
        let launch = MagicContextLaunch {
            host_runner: path(&self.host_runner)?,
            project_root: project_root.to_owned(),
            connection_file: path(&self.connection_file)?,
            storage_dir: path(&self.storage_dir)?,
            config_path: path(&self.config_path)?,
        };
        std::fs::read(&launch.host_runner)?;
        Ok(Some(launch))
    }
}
pub struct Current(pub Arc<dyn oc::Currentness>);
#[async_trait]
impl runner::Currentness for Current {
    async fn still_current(
        &self,
        id: &DeliveryId,
        session: &SessionId,
        class: DeliveryClass,
    ) -> Result<bool, runner::CurrentnessError> {
        self.0
            .still_current(id, session, class)
            .await
            .map_err(|_| runner::CurrentnessError::Unavailable)
    }
}
pub struct Clock(pub Arc<dyn oc::Clock>);
impl runner::Clock for Clock {
    fn now(&self) -> thalamus_harness::ledger::Timestamp {
        self.0.now()
    }
}
/// The module retains Pi's process handle and attaches its stdin/stdout to the runner.
/// Launch directories are fresh and cannot be reused for cross-launch resume, so the
/// runner must not implicitly start a second process outside the module's session slot.
struct NoLaunch;
#[async_trait]
impl runner::Launcher for NoLaunch {
    async fn launch(
        &self,
        _: &HostHandle,
        _: &NativeSessionId,
        _: runner::LaunchMode,
    ) -> Result<runner::PiStdio, runner::LaunchError> {
        Err(runner::LaunchError::Unavailable)
    }
}
// Each launch input stays a separate argument, as in the OpenCode host starts; the optional
// Magic Context binding takes the count past clippy's limit of seven.
#[allow(clippy::too_many_arguments)]
pub async fn start(
    config: &Config,
    root: &Path,
    name: &str,
    project_root: &Path,
    model: Option<&OpenModel>,
    bridge_url: &str,
    launch: &Launch,
    magic_context: Option<&MagicContextLaunch>,
    bootstrap: Option<&crate::management::Bootstrap>,
) -> Result<(lanes::Host, host::PiStdio, HostHandle, NativeSessionId), Error> {
    if !config.agent_dir_root.is_absolute() {
        return Err("pi_agent_dir_root_relative".into());
    }
    std::fs::create_dir_all(&config.agent_dir_root)?;
    let native = NativeSessionId(host::new_session_id());
    let (host, stdio) = host::start(
        host::HostConfig {
            executable: config.executable.clone(),
            node: config.node.clone(),
            project_dir: project_root.to_owned(),
            launch_dir: config.agent_dir_root.join(name),
            session_dir: root.join("pi-sessions").join(name),
            inventory_dir: root.join("pi-hosts"),
            provider: model.map_or_else(|| config.provider.clone(), |m| m.provider.clone()),
            model: model.map_or_else(|| config.model.clone(), |m| m.id.clone()),
            models: config.models.clone(),
            magic_context_owns_history: magic_context.is_some(),
            retry: config.retry.clone(),
            system: bootstrap.and_then(|b| b.system.clone()),
            disabled_builtins: bootstrap
                .and_then(|b| b.disabled_builtins.clone())
                .unwrap_or_default(),
        },
        host::SessionStart::Open(native.0.clone()),
        host::BridgeLaunch {
            extension: config.extension.clone(),
            url: bridge_url.to_owned(),
            token: launch.token.clone(),
            magic_context_host_runner: magic_context.map(|mc| mc.host_runner.clone()),
        },
    )
    .await?;
    Ok((
        lanes::Host::Pi(Arc::new(tokio::sync::Mutex::new(host))),
        stdio,
        HostHandle {
            id: HostId(name.into()),
            harness: HarnessIdentity::Pi,
        },
        native,
    ))
}
pub fn runner(
    ledger: crate::management::SharedLedger,
    current: Arc<dyn oc::Currentness>,
    clock: Arc<dyn oc::Clock>,
    launch: &Launch,
    facts: HostFacts,
    session_id: Option<SessionId>,
) -> runner::Runner {
    runner::Runner::new(
        ledger,
        Arc::new(Current(current)),
        Arc::new(Clock(clock)),
        Arc::new(NoLaunch),
        facts,
        runner::RunnerOptions {
            session_id,
            admission: Arc::new(launch.clone()),
            ..Default::default()
        },
    )
}

#[cfg(test)]
#[path = "pi_mc_tests.rs"]
pub(crate) mod mc_tests;
